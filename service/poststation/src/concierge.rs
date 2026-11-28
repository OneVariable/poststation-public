use std::{collections::HashSet, sync::Arc};

use postcard_rpc::{
    host_client::{
        HostClient, HostErr, IoClosed, MultiSubRxError, MultiSubscription, RawMultiSubscription,
        SchemaReport, TopicReport,
    },
    standard_icd::{GetAllSchemaDataTopic, LoggingTopic, WireError},
    Endpoint, Topic,
};
// TODO this is wrong
use crate::{
    bridging::new_bridge_client,
    config::internal::AllowedBridges,
    stopper::{self, Stopped},
};
use poststation_sim_icd::simulator::GetUniqueIdEndpoint;
use tokio::{sync::mpsc, task::JoinHandle};
use uuid::Uuid;

use crate::{state::Devices, DeviceInfo, LogEntry};

pub type ManageSender = mpsc::Sender<ManageData>;
pub fn manage_queue() -> (ManageSender, mpsc::Receiver<ManageData>) {
    mpsc::channel(64)
}

pub struct ManageData {
    pub observed_id: Uuid,
    pub dinfo: DeviceInfo,
    pub remote: HostClient<WireError>,
}

pub async fn manage_task(
    devices: Arc<Devices>,
    mut rx: mpsc::Receiver<ManageData>,
    tx: ManageSender,
) {
    while let Some(data) = rx.recv().await {
        tracing::debug!("Managing New Device");
        stopper::spawn(manage_task_inner(devices.clone(), tx.clone(), data));
    }
}

struct SetupInfo {
    schema: SchemaReport,
    remote: HostClient<WireError>,
    unique_id: u64,
    lg: JoinHandle<Result<(), Stopped>>,
}

async fn manage_task_setup(
    devices: Arc<Devices>,
    data: ManageData,
) -> Result<SetupInfo, HostErr<WireError>> {
    let ManageData {
        observed_id,
        dinfo,
        remote,
    } = data;
    // Update the state to note that we are attempting to connect.
    devices.mark_connecting(observed_id);

    // Start listening for logs immediately
    // TODO: maybe this goes away once logs are Just topics?
    let logs = remote
        .subscribe_multi::<LoggingTopic>(64)
        .await
        .map_err(|_| HostErr::Closed)?;

    // Get essential device information, like serial number and schema, before
    // entering the "steady state" of managed
    let unique_id = remote.send_resp::<GetUniqueIdEndpoint>(&()).await?;
    let name = twoten::twoten(&unique_id.to_le_bytes());
    let name = core::str::from_utf8(&name).unwrap();
    let name = name.to_string();

    let schema = get_schema(&remote)
        .await
        .map_err(|_| HostErr::BadResponse)?;

    // We now have device name and schemas, and were able to have a bit of a conversation
    // with the device. Let's upgrade it to the "Connected" state.
    devices
        .mark_managed(
            dinfo.clone(),
            observed_id,
            unique_id,
            name.clone(),
            schema.clone(),
            remote.clone(),
        )
        .await;

    let lg = stopper::spawn(collect_logs(devices.clone(), unique_id, name, logs));
    collect_topics(unique_id, remote.clone(), schema.clone(), devices.clone())
        .await
        .map_err(|_| HostErr::Closed)?;
    Ok(SetupInfo {
        schema,
        remote,
        unique_id,
        lg,
    })
}

async fn manage_task_inner(devices: Arc<Devices>, tx: ManageSender, data: ManageData) {
    let observed_id = data.observed_id;
    let unique_id;
    let res = manage_task_setup(devices.clone(), data).await;

    if let Ok(setup) = res {
        unique_id = Some(setup.unique_id);

        let bridging_allowed = match &devices.config().allowed_bridges {
            AllowedBridges::None => false,
            AllowedBridges::Any => true,
            AllowedBridges::Specific(vec) => vec.contains(&setup.unique_id),
        };

        if bridging_allowed && is_bridge_device(&setup.schema) {
            stopper::spawn(bridge_worker(
                setup.unique_id,
                setup.remote.clone(),
                devices.clone(),
                tx.clone(),
            ));
        }

        let _ = setup.lg.await;
        setup.remote.close();
    } else {
        unique_id = None;
    }

    devices.mark_disconnected(observed_id, unique_id).await;
}

use poststation_fw_icd as fwicd;

async fn bridge_worker(
    unique_id: u64,
    client: HostClient<WireError>,
    devices: Arc<Devices>,
    tx: ManageSender,
) {
    let Ok(mut sub) = client
        .subscribe_multi::<fwicd::bridging::BridgeTableTopic>(64)
        .await
    else {
        tracing::error!("Bridge Disconnect");
        return;
    };
    let mut known: HashSet<u64> = HashSet::new();
    loop {
        let Ok(msg) = sub.recv().await else {
            tracing::error!("Bridge Disconnect");
            return;
        };
        let current: HashSet<u64> = msg.sers.into_iter().map(u64::from_le_bytes).collect();
        let added = current.difference(&known);
        let removed = known.difference(&current);

        for dev in added {
            tracing::info!("BRIDGE ADDED => {unique_id:016X}:{dev:016X}");
            let dinfo = DeviceInfo {
                usb_serial_number: Some(format!("{dev:016X}")),
                usb_manufacturer: Some("ESB-Proxy".into()),
                usb_product: Some("ESB-Proxy".into()),
            };
            let devices = &devices;
            if let Some(observed_id) = devices.register_observed(dinfo.clone()) {
                let Ok(remote) = new_bridge_client(client.clone(), *dev).await else {
                    continue;
                };
                let data = ManageData {
                    observed_id,
                    dinfo,
                    remote,
                };
                if tx.send(data).await.is_err() {
                    panic!();
                }
            } else {
                panic!();
            }
        }
        for dev in removed {
            tracing::info!("BRIDGE REMOVED => {unique_id:016X}:{dev:016X}");
        }
        known = current;
    }
}

fn is_bridge_device(schema: &SchemaReport) -> bool {
    let has_bridge_endpoint = schema.endpoints.iter().any(|s| {
        s.path == fwicd::bridging::Host2BridgeEndpoint::PATH
            && s.req_key == fwicd::bridging::Host2BridgeEndpoint::REQ_KEY
            && s.resp_key == fwicd::bridging::Host2BridgeEndpoint::RESP_KEY
    });
    let has_table_topic = schema.topics_out.iter().any(|s| {
        s.path == fwicd::bridging::BridgeTableTopic::PATH
            && s.key == fwicd::bridging::BridgeTableTopic::TOPIC_KEY
    });
    let has_bridge_topic = schema.topics_out.iter().any(|s| {
        s.path == fwicd::bridging::Bridge2HostTopic::PATH
            && s.key == fwicd::bridging::Bridge2HostTopic::TOPIC_KEY
    });
    has_bridge_endpoint && has_table_topic && has_bridge_topic
}

#[tracing::instrument(skip(client, devices))]
async fn collect_topics(
    unique_id: u64,
    client: HostClient<WireError>,
    rpt: SchemaReport,
    devices: Arc<Devices>,
) -> Result<(), IoClosed> {
    for t in rpt.topics_out {
        if [LoggingTopic::TOPIC_KEY, GetAllSchemaDataTopic::TOPIC_KEY].contains(&t.key) {
            continue;
        }
        // If subscribe fails, the client disconnected, nothing to do
        let sub = client.subscribe_multi_raw(t.key, 64).await?;
        stopper::spawn(sub_worker(unique_id, sub, devices.clone(), t));
    }
    Ok(())
}

#[tracing::instrument(skip(devices, logs))]
async fn collect_logs(
    devices: Arc<Devices>,
    unique_id: u64,
    name: String,
    mut logs: MultiSubscription<String>,
) {
    loop {
        let log = match logs.recv().await {
            Ok(l) => l,
            Err(MultiSubRxError::Lagged(lost)) => {
                tracing::warn!(unique_id, lost, "Lost log messages");
                continue;
            }
            Err(MultiSubRxError::IoClosed) => break,
        };
        // NOTE; make the entry BEFORE we lock so we get the timestamp
        // now instead of after the lock
        let entry = LogEntry::new(log.as_str());
        devices.record_log(unique_id, entry);
    }
}

#[tracing::instrument(skip(client))]
async fn get_schema(client: &HostClient<WireError>) -> Result<SchemaReport, String> {
    client
        .get_schema_report()
        .await
        .map_err(|_| String::from("Getting Schema Failed"))
}

#[tracing::instrument(skip(sub, devices, rpt))]
async fn sub_worker(
    unique_id: u64,
    mut sub: RawMultiSubscription,
    devices: Arc<Devices>,
    rpt: TopicReport,
) {
    tracing::info!(unique_id, "Sub worker started");
    loop {
        let frame = match sub.recv().await {
            Ok(f) => f,
            Err(MultiSubRxError::Lagged(lost)) => {
                tracing::warn!(unique_id, lost, "Lost some sub messages");
                continue;
            }
            Err(MultiSubRxError::IoClosed) => {
                break;
            }
        };
        let now = Uuid::now_v7();
        let Ok(_msg) = postcard_dyn::from_slice_dyn(&rpt.ty, frame.body.as_slice()) else {
            // TODO: logs?
            continue;
        };
        devices.record_topic_out(unique_id, now, &rpt, frame.body);
    }
    tracing::warn!(unique_id, "Sub worker ended");
}
