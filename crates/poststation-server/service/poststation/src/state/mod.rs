use std::{
    collections::{HashMap, HashSet},
    fmt::Write,
    marker::PhantomData,
    path::Path,
    sync::Arc,
};

use crate::{
    config::internal::{Devices as DevicesConfig, Storage, StorageMode},
    tracing::TracingEventBorrowed,
    ui::device::MenuState,
    ConnectionState, DeviceInfo, LogEntry,
};
use accessor::{Accessor, PartitionData};
use chrono::Utc;
use fjall::{
    compaction::{Fifo, Strategy},
    Config, PartitionCreateOptions, TransactionalKeyspace, TransactionalPartitionHandle,
};
use postcard_rpc::host_client::{SchemaReport, TopicReport};
use postcard_rpc::{host_client::HostClient, standard_icd::WireError, Key};
use postcard_schema::Schema;
use poststation_api_icd::postsock::{Anchor, Direction};
use rcgen::{BasicConstraints, Certificate, CertificateParams, IsCa, KeyPair, KeyUsagePurpose};
use serde::{de::DeserializeOwned, Serialize};
use state_types::{
    Certificates, DeviceState, EndpointKey, LogKey, ObservedDevice, ObservedState,
    Serial64, TopicKey, TopicKeySPKPrefix, EndpointKeyPrefix,
};
use tokio::sync::RwLock;
use tracing_serde_structured::{
    CowString, DebugRecord, SerializeEvent, SerializeRecordFields, SerializeValue,
};
use uuid::Uuid;

pub mod accessor;
pub mod state_types;

#[allow(clippy::result_unit_err)]
pub fn converter<T, U>(t_ser: &[u8]) -> Result<Vec<u8>, ()>
where
    T: Schema + DeserializeOwned,
    U: Schema + Serialize,
    U: TryFrom<T>,
{
    let t: T = postcard::from_bytes(t_ser).map_err(drop)?;
    let u: U = t.try_into().map_err(drop)?;
    postcard::to_stdvec(&u).map_err(drop)
}

fn default(_: &Storage) -> PartitionCreateOptions {
    Default::default()
}

fn cfg_devices(sto: &Storage) -> PartitionCreateOptions {
    match sto.devices {
        StorageMode::Unlimited => Default::default(),
        StorageMode::FifoMiB(m) => PartitionCreateOptions::default()
            .compaction_strategy(Strategy::Fifo(Fifo::new(1024 * 1024 * m, None))),
    }
}

fn cfg_tracing(sto: &Storage) -> PartitionCreateOptions {
    match sto.tracing {
        StorageMode::Unlimited => Default::default(),
        StorageMode::FifoMiB(m) => PartitionCreateOptions::default()
            .compaction_strategy(Strategy::Fifo(Fifo::new(1024 * 1024 * m, None))),
    }
}

fn cfg_endpoints(sto: &Storage) -> PartitionCreateOptions {
    match sto.endpoints {
        StorageMode::Unlimited => Default::default(),
        StorageMode::FifoMiB(m) => PartitionCreateOptions::default()
            .compaction_strategy(Strategy::Fifo(Fifo::new(1024 * 1024 * m, None))),
    }
}

fn cfg_topics_in(sto: &Storage) -> PartitionCreateOptions {
    match sto.topics_in {
        StorageMode::Unlimited => Default::default(),
        StorageMode::FifoMiB(m) => PartitionCreateOptions::default()
            .compaction_strategy(Strategy::Fifo(Fifo::new(1024 * 1024 * m, None))),
    }
}

fn cfg_topics_out(sto: &Storage) -> PartitionCreateOptions {
    match sto.topics_out {
        StorageMode::Unlimited => Default::default(),
        StorageMode::FifoMiB(m) => PartitionCreateOptions::default()
            .compaction_strategy(Strategy::Fifo(Fifo::new(1024 * 1024 * m, None))),
    }
}

fn cfg_logs(sto: &Storage) -> PartitionCreateOptions {
    match sto.logs {
        StorageMode::Unlimited => Default::default(),
        StorageMode::FifoMiB(m) => PartitionCreateOptions::default()
            .compaction_strategy(Strategy::Fifo(Fifo::new(1024 * 1024 * m, None))),
    }
}

use crate::devices_maker;
devices_maker! {
    | Partition    | KeyTy          | ValTy                 | ConfigFn          |
    | ---------    | -----          | -----                 | --------          |
    | observed     | Uuid           | ObservedDevice        | default           |
    | devices      | Serial64       | DeviceState           | cfg_devices       |
    | logs         | LogKey         | String                | cfg_logs          |
    | topics       | TopicKey       | Vec<u8>               | cfg_topics_out    |
    | topics_in    | TopicKey       | Vec<u8>               | cfg_topics_in     |
    | endpoints    | EndpointKey    | Vec<u8>               | cfg_endpoints     |
    | tracing      | Uuid           | TracingEventBorrowed  | cfg_tracing       |
    | certificates | Uuid           | Certificates          | default           |
}

type Fixer = fn(&TransactionalKeyspace, &mut HashSet<PartitionData>) -> bool;

const FIXERS: &[Fixer] = &[remove_auth_v1, remove_auth_v2];

fn remove_auth_v1(db: &TransactionalKeyspace, history_record: &mut HashSet<PartitionData>) -> bool {
    const PARTITION: &str = "auth";
    use state_types::deprecated::AuthStatus;

    let expected = PartitionData {
        name: PARTITION.into(),
        key_key: Key::for_path::<Uuid>(PARTITION),
        val_key: Key::for_path::<AuthStatus>(PARTITION),
        key_ty: Uuid::SCHEMA.into(),
        val_ty: AuthStatus::SCHEMA.into(),
    };
    if history_record.remove(&expected) {
        println!("MIGRATION: Removed authv1 table - '{PARTITION}'");
        // Just delete the partition
        db.delete_partition(db.open_partition(PARTITION, Default::default()).unwrap())
            .unwrap();
        true
    } else {
        false
    }
}

fn remove_auth_v2(db: &TransactionalKeyspace, history_record: &mut HashSet<PartitionData>) -> bool {
    const PARTITION: &str = "auth2";
    use state_types::deprecated::AuthStatus2;

    let expected = PartitionData {
        name: PARTITION.into(),
        key_key: Key::for_path::<Uuid>(PARTITION),
        val_key: Key::for_path::<AuthStatus2>(PARTITION),
        key_ty: Uuid::SCHEMA.into(),
        val_ty: AuthStatus2::SCHEMA.into(),
    };
    if history_record.remove(&expected) {
        println!("MIGRATION: Removed authv2 table - '{PARTITION}'");
        db.delete_partition(db.open_partition(PARTITION, Default::default()).unwrap())
            .unwrap();
        true
    } else {
        false
    }
}

impl AccessTable {
    fn consistency_check(&self, db: &TransactionalKeyspace) {
        let current_schema: HashSet<PartitionData> = self.metadata_report();
        let mut txn = db.write_tx();

        let Some((k, v)) = txn.last_key_value(&self.metadata).unwrap() else {
            let now = Uuid::now_v7();
            let k = postcard::to_stdvec(&now).unwrap();
            let v = postcard::to_stdvec(&current_schema).unwrap();
            txn.insert(&self.metadata, k, v);
            txn.commit().unwrap();
            return;
        };

        let _key = postcard::from_bytes::<Uuid>(&k).unwrap();
        let val = postcard::from_bytes::<Vec<PartitionData>>(&v).unwrap();
        let mut newest_db_schema: HashSet<PartitionData> = val.into_iter().collect();

        // Apply fixups BEFORE we check
        let mut touchups_made = false;
        for f in FIXERS {
            touchups_made |= f(db, &mut newest_db_schema);
        }

        if (newest_db_schema == current_schema) && !touchups_made {
            return;
        }

        let mut subtractions: Vec<PartitionData> = newest_db_schema
            .difference(&current_schema)
            .cloned()
            .collect();
        let mut additions: Vec<PartitionData> = current_schema
            .difference(&newest_db_schema)
            .cloned()
            .collect();

        let mut any_subs = false;
        let mut unhandled_changes = false;
        while let Some(sub) = subtractions.pop() {
            // is there a removal matching this?
            if let Some(pos) = additions.iter().position(|add| add.name == sub.name) {
                unhandled_changes = true;
                let add = additions.swap_remove(pos);
                println!("We need a conversion for {}", sub.name);
                if sub.key_ty != add.key_ty {
                    println!("  - K: {}", sub.key_ty);
                    println!("  + K: {}", add.key_ty);
                }
                if sub.val_ty != add.val_ty {
                    println!("  - V: {}", sub.val_ty);
                    println!("  + V: {}", add.val_ty);
                }
            } else {
                any_subs = true;
                println!("Pure subtraction for {}", sub.name);
                println!("  - K: {}", sub.key_ty);
                println!("  - V: {}", sub.val_ty);
            }
        }

        while let Some(add) = additions.pop() {
            tracing::info!(
                partition = add.name,
                new_key = %add.key_ty,
                new_val = %add.val_ty,
                "New table added",
            );
        }

        if any_subs || unhandled_changes {
            println!("ERROR: Differences");
            panic!("Mismatch");
        } else {
            // We only made additions OR a touchup was made, just record the new schema
            let now = Uuid::now_v7();
            let k = postcard::to_stdvec(&now).unwrap();
            let v = postcard::to_stdvec(&current_schema).unwrap();
            txn.insert(&self.metadata, k, v);
            txn.commit().unwrap();
        }
    }
}

pub struct Devices {
    table: AccessTable,
    db: TransactionalKeyspace,
    conns: RwLock<HashMap<u64, HostClient<WireError>>>,
    dev_config: DevicesConfig,
}

impl Devices {
    pub fn new(path: &Path, sto_config: Storage, dev_config: DevicesConfig) -> Arc<Self> {
        let keyspace = Config::new(path).open_transactional().unwrap();
        let me = Arc::new(Self {
            table: AccessTable::new_inner(&keyspace, &sto_config),
            db: keyspace,
            conns: RwLock::new(HashMap::new()),
            dev_config,
        });

        me.table.consistency_check(&me.db);

        {
            // Purge the observed list prior to start, this removes old observed data
            // TODO: Keep all observed, and just mark to disconnected?
            let mut txn = me.db.write_tx();
            me.table.observed().remove_all(&mut txn);

            // Mark all devices as Disconnected
            me.table.devices().filter_update_vals(&mut txn, |v| {
                let update = v.connected != ConnectionState::Disconnected;
                v.connected = ConnectionState::Disconnected;
                update
            });

            txn.commit().unwrap();
        }

        me
    }

    pub fn config(&self) -> &DevicesConfig {
        &self.dev_config
    }

    /// Check CA certificates, and (re)create if necessary
    pub fn check_create_certs(&self) -> (String, Certificate, KeyPair) {
        let mut txn = self.db.write_tx();
        let mut cert = self.table.certificates().get_mut_latest(&mut txn);

        loop {
            if let Some(c) = cert.take() {
                let Ok(deser_ca_cert) = CertificateParams::from_ca_cert_pem(&c.ca_cert) else {
                    continue;
                };
                let Ok(deser_ca_key) = KeyPair::from_pem(&c.cert_key) else {
                    continue;
                };
                let Ok(deser_ca_cert) = deser_ca_cert.self_signed(&deser_ca_key) else {
                    continue;
                };
                drop(txn);
                tracing::info!("Loaded CA certificate");
                // TODO: Any further validation?
                return (c.ca_cert, deser_ca_cert, deser_ca_key);
            } else {
                //
                // CA
                //
                let mut params = CertificateParams::default();
                params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
                params.key_usages.push(KeyUsagePurpose::DigitalSignature);
                params.key_usages.push(KeyUsagePurpose::KeyCertSign);
                params.key_usages.push(KeyUsagePurpose::CrlSign);
                params
                    .distinguished_name
                    .push(rcgen::DnType::OrganizationName, "OneVariable GmbH");

                use ring::signature::EcdsaKeyPair;
                use ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING;

                let rng = ring::rand::SystemRandom::new();
                let alg = &rcgen::PKCS_ECDSA_P256_SHA256;
                let pkcs8_bytes =
                    EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &rng)
                        .or(Err(rcgen::Error::RingUnspecified))
                        .unwrap();
                let key_pair =
                    rcgen::KeyPair::from_pkcs8_der_and_sign_algo(&pkcs8_bytes.as_ref().into(), alg)
                        .unwrap();
                let ca_cert = params.self_signed(&key_pair).unwrap();

                let ca_cert_pem = ca_cert.pem();
                let private_key_pem = key_pair.serialize_pem();

                // Now save this as a new entry
                let new_certs = Certificates {
                    ca_cert: ca_cert_pem.clone(),
                    cert_key: private_key_pem.clone(),
                };
                self.table
                    .certificates()
                    .insert(&mut txn, Uuid::now_v7(), new_certs);
                txn.commit().unwrap();
                tracing::info!("Generated new CA certificate");
                return (ca_cert.pem(), ca_cert, key_pair);
            }
        }
    }

    /// Register an observed device.
    ///
    /// If this is a new device that should be managed, then a UUID is returned
    /// that matches the device ID in the observed partition.
    pub fn register_observed(&self, info: DeviceInfo) -> Option<Uuid> {
        let mut txn = self.db.write_tx();

        // does this device info already exist?
        let exists = self
            .table
            .observed()
            .find(&mut txn, |(_k, v)| v.info == info);

        if let Some((key, mut dev)) = exists {
            match dev.state {
                ObservedState::Disconnected => {
                    // Device has reconnected, update the state
                    dev.state = ObservedState::Observed;
                }
                ObservedState::Ignored { until } => {
                    // Device has finished its time out
                    let now = Utc::now();
                    if until > now {
                        // still ignored
                        return None;
                    }
                    dev.state = ObservedState::Observed;
                }
                ObservedState::Observed
                | ObservedState::Connecting
                | ObservedState::ManagedConnected => {
                    // already observed, ignore
                    return None;
                }
            }
            // If we didn't return, then we need to update the state.
            self.table.observed().insert(&mut txn, key, dev);
            txn.commit().unwrap();
            Some(key)
        } else {
            // Device wasn't known previously, create a new record
            let id = Uuid::now_v7();
            let new_device = ObservedDevice {
                info,
                state: ObservedState::Observed,
            };
            self.table.observed().insert(&mut txn, id, new_device);
            txn.commit().unwrap();
            Some(id)
        }
    }

    pub fn mark_connecting(&self, observed_id: Uuid) {
        let mut txn = self.db.write_tx();
        self.table.observed().update(&mut txn, &observed_id, |dev| {
            assert_eq!(dev.state, ObservedState::Observed);
            dev.state = ObservedState::Connecting;
        });
        txn.commit().unwrap();
    }

    pub async fn mark_managed(
        &self,
        info: DeviceInfo,
        observed_id: Uuid,
        unique_id: u64,
        name: String,
        schema: SchemaReport,
        client: HostClient<WireError>,
    ) {
        {
            let mut txn = self.db.write_tx();
            let serial = Serial64::from(unique_id);

            // First, upsert the device in the device table
            //
            // TODO: So uh, if we're HOLDING a transaction, we can't use tracing. That's annoying
            let to_write = if let Some(mut dev) = self.table.devices().get_mut(&mut txn, &serial) {
                if dev.name != name {
                    dev.name = name;
                }
                if dev.serial != unique_id {
                    panic!();
                }
                if dev.schema != schema {
                    dev.schema = schema;
                }
                dev.connected = ConnectionState::Connected;
                dev
            } else {
                DeviceState {
                    info: info.clone(),
                    serial: unique_id,
                    name,
                    connected: ConnectionState::Connected,
                    schema,
                    menu_state: MenuState::Info,
                }
            };
            self.table.devices().insert(&mut txn, serial, to_write);

            // Then, mark the device as managed
            let od = ObservedDevice {
                info,
                state: ObservedState::ManagedConnected,
            };
            self.table.observed().insert(&mut txn, observed_id, od);
            txn.commit().unwrap();
        }

        // And add the connection to the table
        {
            let mut wrconn = self.conns.write().await;
            wrconn.insert(unique_id, client);
        }
    }

    pub async fn mark_disconnected(&self, observed_id: Uuid, unique_id: Option<u64>) {
        {
            let mut txn = self.db.write_tx();

            // First mark the device disconnected
            if let Some(unique_id) = unique_id {
                let serial = Serial64::from(unique_id);
                self.table.devices().update(&mut txn, &serial, |dev| {
                    dev.connected = ConnectionState::Disconnected;
                });
            }

            // then update the observation table
            self.table.observed().update(&mut txn, &observed_id, |od| {
                od.state = ObservedState::Disconnected;
            });

            txn.commit().unwrap();
        }

        if let Some(unique_id) = unique_id {
            let mut wrconn = self.conns.write().await;
            wrconn.remove(&unique_id);
        }
    }

    pub async fn get_conn(&self, unique_id: u64) -> Option<HostClient<WireError>> {
        let rdconn = self.conns.read().await;
        rdconn.get(&unique_id).cloned()
    }

    #[tracing::instrument(skip(self))]
    pub fn record_log(&self, unique_id: u64, log: LogEntry) {
        tracing::debug!(device = unique_id, len = log.msg.len(), "Log publish",);
        let mut txn = self.db.write_tx();
        self.table.logs().insert(
            &mut txn,
            LogKey {
                serial: unique_id.into(),
                id: log.id,
            },
            log.msg,
        );
        txn.commit().unwrap();
    }

    #[tracing::instrument(skip(self, topic, value))]
    pub fn record_topic_out(&self, unique_id: u64, id: Uuid, topic: &TopicReport, value: Vec<u8>) {
        tracing::debug!(topic = topic.path, len = value.len(), "Topic publish out",);
        let key = TopicKey {
            serial: unique_id.into(),
            path: topic.path.clone(),
            key: topic.key,
            id,
        };
        let mut txn = self.db.write_tx();
        self.table.topics().insert(&mut txn, key, value);
        txn.commit().unwrap();
    }

    #[tracing::instrument(skip(self, topic, value))]
    pub fn record_topic_in(&self, unique_id: u64, id: Uuid, topic: &TopicReport, value: Vec<u8>) {
        tracing::debug!(topic = topic.path, len = value.len(), "Topic publish in",);
        let key = TopicKey {
            serial: unique_id.into(),
            path: topic.path.clone(),
            key: topic.key,
            id,
        };
        let mut txn = self.db.write_tx();
        self.table.topics_in().insert(&mut txn, key, value);
        txn.commit().unwrap();
    }

    pub fn record_endpoint(
        &self,
        unique_id: u64,
        pair_id: Uuid,
        path: String,
        key: Key,
        seq_no: u32,
        body: Vec<u8>,
    ) {
        let msg_id = Uuid::now_v7();
        let key = EndpointKey {
            serial: unique_id.into(),
            path,
            pair_id,
            key,
            seq_no,
            msg_id,
        };
        let mut txn = self.db.write_tx();
        self.table.endpoints().insert(&mut txn, key, body);
        txn.commit().unwrap();
    }

    pub fn record_trace(&self, id: Uuid, event: &TracingEventBorrowed<'_>) {
        // TODO: Be very careful that we NEVER do tracing in this path, otherwise we might
        // hit recursion!
        let id = postcard::to_stdvec(&id).unwrap();
        let value = event.to_bytes();
        let mut txn = self.db.write_tx();
        txn.insert(&self.table.tracing, id, value);
        txn.commit().unwrap();
    }

    pub fn all_devices(&self) -> Vec<(Serial64, DeviceState)> {
        let txn = self.db.read_tx();
        self.table.devices().collect_all(&txn)
    }

    pub fn most_recent_topics_out_by_path_key(
        &self,
        serial: Serial64,
        path: &str,
        key: Key,
        ct: usize,
    ) -> Vec<(TopicKey, Vec<u8>)> {
        let prefix = TopicKeySPKPrefix { serial, path, key };
        let prefix = postcard::to_stdvec(&prefix).unwrap();
        let txn = self.db.read_tx();
        self.table.topics().collect_last_n_prefix(&txn, &prefix, ct)
    }

    pub fn most_recent_topics_in_by_path_key(
        &self,
        serial: Serial64,
        path: &str,
        key: Key,
        ct: usize,
    ) -> Vec<(TopicKey, Vec<u8>)> {
        let prefix = TopicKeySPKPrefix { serial, path, key };
        let prefix = postcard::to_stdvec(&prefix).unwrap();
        let txn = self.db.read_tx();
        self.table.topics_in().collect_last_n_prefix(&txn, &prefix, ct)
    }

    pub fn most_recent_endpoints(
        &self,
        serial: Serial64,
        path: &str,
        ct: usize,
    ) -> Vec<(EndpointKey, Vec<u8>)> {
        let prefix = EndpointKeyPrefix {
            serial,
            path,
        };
        let prefix = postcard::to_stdvec(&prefix).unwrap();
        let txn = self.db.read_tx();
        self.table
            .endpoints()
            .collect_last_n_prefix(&txn, &prefix, ct)
    }

    pub fn anchored_logs(
        &self,
        serial: Serial64,
        start: Anchor,
        dir: Direction,
        ct: usize,
    ) -> Vec<(LogKey, String)> {
        let start: Uuid = match start {
            Anchor::Uuid(uuidv7) => uuidv7.into(),
            Anchor::UnixMsTs(ts) => Uuid::from_fields((ts >> 16) as u32, ts as u16, 0, &[0u8; 8]),
        };

        match dir {
            Direction::Before => self.anchored_logs_rev(serial, start, ct),
            Direction::After => self.anchored_logs_fwd(serial, start, ct),
        }
    }

    fn anchored_logs_fwd(&self, serial: Serial64, start: Uuid, ct: usize) -> Vec<(LogKey, String)> {
        // going FORWARDS, the start is the UUID, and the end is infinity
        let start_prefix = postcard::to_stdvec(&LogKey { serial, id: start }).unwrap();
        let end_prefix = postcard::to_stdvec(&LogKey {
            serial,
            id: Uuid::max(),
        })
        .unwrap();
        let txn = self.db.read_tx();
        self.table
            .logs()
            .collect_n_range_forward(&txn, &start_prefix, &end_prefix, ct)
    }

    fn anchored_logs_rev(&self, serial: Serial64, start: Uuid, ct: usize) -> Vec<(LogKey, String)> {
        // going BACKWARDS, the start is 0, and the end is UUID
        let start_prefix = postcard::to_stdvec(&LogKey {
            serial,
            id: Uuid::nil(),
        })
        .unwrap();
        let end_prefix = postcard::to_stdvec(&LogKey { serial, id: start }).unwrap();
        let txn = self.db.read_tx();
        self.table
            .logs()
            .collect_n_range_backwards(&txn, &start_prefix, &end_prefix, ct)
    }

    pub fn most_recent_logs(&self, serial: Serial64, ct: usize) -> Vec<(LogKey, String)> {
        let prefix = postcard::to_stdvec(&serial).unwrap();
        let txn = self.db.read_tx();
        self.table.logs().collect_last_n_prefix(&txn, &prefix, ct)
    }

    pub fn get_device(&self, serial: Serial64) -> Option<DeviceState> {
        let txn = self.db.read_tx();
        self.table.devices().get(&txn, &serial)
    }

    pub fn most_recent_traces(&self, ct: usize) -> Vec<(Uuid, SerializeEvent<'static>)> {
        let txn = self.db.read_tx();
        txn.iter(&self.table.tracing)
            .rev()
            .filter_map(Result::ok)
            .filter_map(|(k, v)| {
                let key = postcard::from_bytes::<Uuid>(&k).unwrap();
                let val = postcard::from_bytes::<TracingEventBorrowed>(&v).unwrap();
                let TracingEventBorrowed::Event { event } = val else {
                    return None;
                };
                Some((key, event.to_owned()))
            })
            .take(ct)
            .collect()
    }
}

pub fn fmt_event(event: &SerializeEvent<'_>) -> String {
    let mut out = String::new();

    if let Some(m) = event.metadata.module_path.as_ref() {
        let _ = write!(&mut out, "{}", m.as_str());
        if let Some(l) = event.metadata.line {
            let _ = write!(&mut out, ":{} ", l);
        } else {
            let _ = write!(&mut out, " ");
        }
    }

    match &event.fields {
        SerializeRecordFields::Ser(_) => unreachable!(),
        SerializeRecordFields::De(d) => {
            // Special case println-like messages
            let get = d
                .get(&CowString::Borrowed("message"))
                .or_else(|| d.get(&CowString::Owned("message".to_string())));
            if let Some(v) = get {
                let v2 = match v {
                    SerializeValue::Debug(DebugRecord::De(v)) => Some(v.as_str()),
                    SerializeValue::Str(v) => Some(v.as_str()),
                    _ => panic!("{v:?}"),
                };
                if let Some(v3) = v2 {
                    let _ = write!(&mut out, "'{v3}' ");
                } else {
                    panic!("{v:?}");
                }
            }

            if d.len() > 1
                || d.first_key_value()
                    .is_some_and(|(k, _v)| k.as_str() != "message")
            {
                let _ = write!(&mut out, "{{ ");
                for (f, v) in d.iter() {
                    if f.as_str() == "message" {
                        continue;
                    }
                    let val = match v {
                        SerializeValue::Debug(v) => match v {
                            DebugRecord::Ser(_) => unreachable!(),
                            DebugRecord::De(v) => format!("'{}'", v.as_str()),
                        },
                        SerializeValue::Str(v) => format!("'{}'", v.as_str()),
                        SerializeValue::F64(v) => format!("{v}"),
                        SerializeValue::I64(v) => format!("{v}"),
                        SerializeValue::U64(v) => format!("{v}"),
                        SerializeValue::Bool(v) => format!("{v}"),
                        _ => todo!(),
                    };
                    let _ = write!(&mut out, "{}: {val}, ", f.as_str());
                }
                let _ = write!(&mut out, "}}");
            }
        }
    }
    out
}
