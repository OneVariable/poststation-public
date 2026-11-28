use std::{
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use postcard_rpc::{
    define_dispatch,
    header::{VarHeader, VarSeqKind},
    host_client::HostClient,
    server::{impls::test_channels::ChannelWireTx, Dispatch, Sender},
    standard_icd::WireError,
};
use rand::{seq::SliceRandom, thread_rng, Rng};
use tokio::{
    select,
    sync::mpsc,
    time::{interval, sleep, sleep_until},
};

use crate::{
    concierge::{ManageData, ManageSender},
    state::Devices,
    stopper, ConnectionState,
};

use postcard_rpc::host_client::test_channels as client;
use postcard_rpc::server::impls::test_channels::dispatch_impl::{
    new_server_stoppable, Settings, Stopper, WireRxImpl, WireSpawnImpl, WireTxImpl,
};

struct Context {
    id: u64,
    color: Rgb8,
    stopper: Arc<OnceLock<Stopper>>,
}

use poststation_sim_icd::simulator::*;

define_dispatch! {
    app: SimulatorApp;
    spawn_fn: stopper_spawn;
    tx_impl: WireTxImpl;
    spawn_impl: WireSpawnImpl;
    context: Context;

    endpoints: {
        // This is the list you get from the `endpoints()` macro
        list: ENDPOINT_LIST;

        // These are all of your endpoints and the handlers they map to
        | EndpointTy            | kind      | handler               |
        | ----------            | ----      | -------               |
        | GetUniqueIdEndpoint   | blocking  | handle_unique_id      |
        | RebootToPicoBoot      | blocking  | handle_picoboot       |
        | SetStatusLed          | blocking  | handle_led_set        |
        | GetStatusLed          | blocking  | handle_led_get        |
    };
    topics_in: {
        // This is the list you get from the `topics!()` macro
        list: TOPICS_IN_LIST;

        // These are the incoming topics and the handlers they map to
        | TopicTy           | kind      | handler               |
        | ----------        | ----      | -------               |
    };
    topics_out: {
        // This is the list you get from the `topics!()` macro
        list: TOPICS_OUT_LIST;

        // NOTE: outgoing topics don't have any handlers!
    };
}

fn new_device(id: u64) -> HostClient<WireError> {
    // this sucks
    let aos = Arc::new(OnceLock::new());
    let app = SimulatorApp::new(
        Context {
            id,
            color: Rgb8 { r: 0, g: 0, b: 0 },
            stopper: aos.clone(),
        },
        WireSpawnImpl {},
    );
    let (client_tx, server_rx) = mpsc::channel(64);
    let (server_tx, client_rx) = mpsc::channel(64);

    let cwrx = WireRxImpl::new(server_rx);
    let cwtx = WireTxImpl::new(server_tx);

    let kkind = app.min_key_len();
    let (mut server, stopper) = new_server_stoppable(
        app,
        Settings {
            tx: cwtx,
            rx: cwrx,
            buf: 1024,
            kkind,
        },
    );
    let sender = server.sender();
    aos.set(stopper).map_err(drop).unwrap();
    stopper::spawn(pub_task(sender));
    stopper::spawn(async move {
        server.run().await;
    });

    client::new_from_channels(client_tx, client_rx, VarSeqKind::Seq1)
}

fn handle_led_get(context: &mut Context, _hdr: VarHeader, _req: ()) -> Rgb8 {
    context.color
}

fn handle_led_set(context: &mut Context, _hdr: VarHeader, req: Rgb8) {
    context.color = req;
}

fn handle_unique_id(context: &mut Context, _hdr: VarHeader, _req: ()) -> u64 {
    context.id
}

fn handle_picoboot(context: &mut Context, _hdr: VarHeader, _req: ()) {
    context.stopper.get().unwrap().stop();
}

const MESSAGES: &[&str] = &[
    "I hope you have a nice day",
    "Reticulating splines",
    "Increasing maximum power",
    "Performing calibrations",
    "Calibrations complete",
    "Processing bulk data",
    "Performing cleanup actions",
    "Below minimum threshold",
    "Holding within tolerances",
    "Restarting control system",
    "Unexpected: Everything went better than expected",
    "Device operating normally",
    "Synchronization locked, continuing",
    "Starting path traversal",
    "Sensor reconfigured",
    "Enumerating decision tree nodes",
    "Starting data transfer",
    "Data transfer continuing",
    "Data transfer interrupted",
    "Data transfer complete",
    "Tuning control parameters",
    "Boot sequence started",
    "Boot sequence completed",
    "Beginning power-on self check",
    "Power-on self check completed",
    "Status: Nominal",
    "Overclocking to meet demand",
    "Unusual reading detected",
    "TODO: What? How did we even get here?",
    "Untrusted data received",
    "Rejected unexpected values from sensor",
    "Beginning entropy collection",
    "Maximum entropy reached",
    "Telemetry link established",
    "Launching decoy flares",
];

async fn pub_task(sender: Sender<ChannelWireTx>) {
    let mut next_log = Instant::now();
    let mut num_tick = interval(Duration::from_millis(500));
    let mut num_ctr = 0;

    loop {
        select! {
            _ = num_tick.tick() => {
                let num = (num_ctr as f64) * std::f64::consts::PI;
                let res = sender
                    .publish::<SomeNumber>(
                        postcard_rpc::header::VarSeq::Seq4(num_ctr),
                        &Temperature { temp: num },
                    )
                    .await;

                if res.is_err() {
                    tracing::warn!("Simulator publish task ending");
                    return;
                }
                num_ctr = num_ctr.wrapping_add(1);
            }
            _ = sleep_until(next_log.into()) => {
                let msg = MESSAGES.choose(&mut thread_rng()).unwrap();
                let res = sender.log_str(msg).await;
                if res.is_err() {
                    tracing::warn!("Simulator logging task ending");
                    return;
                }
                next_log = Instant::now() + Duration::from_millis(thread_rng().gen_range(500..5000));
            }
        }
    }
}

pub async fn device_manager(devices: Arc<Devices>, count: u8, manageq: ManageSender) {
    for _ in 0..count {
        sleep(Duration::from_millis(2345)).await;

        // Can we find an existing, unused device to pretend to be?
        let potential = devices
            .all_devices()
            .into_iter()
            .filter(|(_ser, info)| {
                info.connected == ConnectionState::Disconnected
                    && info.info.usb_manufacturer.as_deref() == Some("Simulator")
                    && info.info.usb_product.as_deref() == Some("Product")
            })
            .collect::<Vec<_>>();
        let pick = potential.choose(&mut thread_rng());

        if let Some((ser, info)) = pick {
            tracing::info!("Reusing existing sim device");
            let conn = new_device((*ser).into());
            let id = devices.register_observed(info.info.clone()).unwrap();
            let data = ManageData {
                observed_id: id,
                dinfo: info.info.clone(),
                remote: conn,
            };
            if manageq.send(data).await.is_err() {
                return;
            }
        } else {
            tracing::info!("Making up a new guy to simulate");
            let id: u64 = thread_rng().gen();

            let info = crate::DeviceInfo {
                usb_serial_number: Some(format!("{id:016X}")),
                usb_manufacturer: Some("Simulator".to_string()),
                usb_product: Some("Product".to_string()),
            };
            let conn = new_device(id);
            let id = devices.register_observed(info.clone()).unwrap();

            let data = ManageData {
                observed_id: id,
                dinfo: info,
                remote: conn,
            };
            if manageq.send(data).await.is_err() {
                return;
            }
        }
    }

    sleep(Duration::from_secs(30)).await;
}
