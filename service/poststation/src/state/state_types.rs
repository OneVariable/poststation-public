use chrono::{DateTime, Utc};
use postcard_rpc::{host_client::SchemaReport, Key};
use postcard_schema::Schema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{ui::device::MenuState, ConnectionState, DeviceInfo};

#[derive(Debug, Serialize, Deserialize, Schema)]
pub struct Certificates {
    pub ca_cert: String,
    pub cert_key: String,
}

#[derive(Debug, Serialize, Deserialize, Schema)]
pub struct DeviceState {
    pub info: DeviceInfo,
    pub serial: u64,
    pub name: String,
    pub connected: ConnectionState,
    pub schema: SchemaReport,

    // stinky
    pub menu_state: MenuState,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Schema)]
pub enum ObservedState {
    Disconnected,
    Observed,
    Ignored { until: DateTime<Utc> },
    Connecting,
    ManagedConnected,
}

#[derive(Debug, Serialize, Deserialize, Schema)]
pub struct ObservedDevice {
    pub info: DeviceInfo,
    pub state: ObservedState,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Schema)]
pub struct Serial64([u8; 8]);

impl From<u64> for Serial64 {
    fn from(value: u64) -> Self {
        Self(value.to_be_bytes())
    }
}

impl From<Serial64> for u64 {
    fn from(val: Serial64) -> Self {
        u64::from_be_bytes(val.0)
    }
}

#[derive(Debug, Serialize, Deserialize, Schema)]
pub struct LogKey {
    pub serial: Serial64,
    pub id: Uuid,
}

#[derive(Debug, Serialize, Deserialize, Schema)]
pub struct TopicKey {
    pub serial: Serial64,
    pub path: String,
    pub key: Key,
    pub id: Uuid,
}

#[derive(Debug, Serialize, Deserialize, Schema)]
pub struct TopicKeySPKPrefix<'a> {
    pub serial: Serial64,
    pub path: &'a str,
    pub key: Key,
}

#[derive(Debug, Serialize, Deserialize, Schema)]
pub struct EndpointKeyPrefix<'a> {
    pub serial: Serial64,
    pub path: &'a str,
}

#[derive(Debug, Serialize, Deserialize, Schema)]
pub struct EndpointKey {
    pub serial: Serial64,
    pub path: String,
    // Note that we encode the pair UUID *before* the other data, to make it easier to
    // filter request + response pairs
    pub pair_id: Uuid,
    pub key: Key,
    pub seq_no: u32,
    pub msg_id: Uuid,
}

pub mod deprecated {
    use super::*;

    // The `auth2` partition held license activation records. These types are
    // kept only so `remove_auth_v2` can match the old schema; their names and
    // shapes must not change.
    #[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Schema)]
    pub enum AuthStatus2 {
        Unauthenticated,
        TokenEntered(Uuid),
        Activation(Activation),
        ValidationSuccess,
        ValidationConnectionFailure,
    }

    #[derive(Debug, PartialEq, Clone, Serialize, Deserialize, Schema)]
    pub struct Activation {
        pub fingerprint: Vec<u8>,
        pub fingerprint_signature: Vec<u8>,
        pub ls_response: String,
        pub ls_signature: Vec<u8>,
    }

    #[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Schema)]
    pub enum AuthStatus {
        Unauthenticated,
        TokenEntered {
            license_key: Uuid,
        },
        TokenValidated {
            license_key: Uuid,
            instance_key: Uuid,
            check: Uuid,
        },
    }
}
