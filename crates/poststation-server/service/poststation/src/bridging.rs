use std::fmt::{Debug, Display};

use postcard_rpc::{
    header::VarSeqKind,
    host_client::{HostClient, MultiSubscription, WireRx, WireSpawn, WireTx},
    standard_icd::{WireError, ERROR_PATH},
};
use poststation_fw_icd::bridging::{
    Bridge2HostTopic, BridgeTable, BridgeTableTopic, Host2BridgeEndpoint, ProxyMessage,
};
use tokio::select;

use crate::stopper;

pub async fn new_bridge_client(
    bridge: HostClient<WireError>,
    serial: u64,
) -> Result<HostClient<WireError>, String> {
    let serial = serial.to_le_bytes();
    let Ok(data_sub) = bridge.subscribe_multi::<Bridge2HostTopic>(64).await else {
        return Err("Failed to open data sub".into());
    };
    let Ok(table_sub) = bridge.subscribe_multi::<BridgeTableTopic>(64).await else {
        return Err("Failed to open table sub".into());
    };

    let client = HostClient::new_with_wire(
        BridgeTx {
            serial,
            client: bridge.clone(),
        },
        BridgeRx {
            serial,
            _client: bridge.clone(),
            data_sub,
            table_sub,
        },
        TokSpawn,
        VarSeqKind::Seq2,
        ERROR_PATH,
        64,
    );
    Ok(client)
}

struct TokSpawn;
impl WireSpawn for TokSpawn {
    fn spawn(&mut self, fut: impl std::future::Future<Output = ()> + Send + 'static) {
        _ = stopper::spawn(fut);
    }
}

pub struct BridgeTx {
    serial: [u8; 8],
    client: HostClient<WireError>,
}

pub struct BridgeRx {
    _client: HostClient<WireError>,
    serial: [u8; 8],
    data_sub: MultiSubscription<ProxyMessage>,
    table_sub: MultiSubscription<BridgeTable>,
}

#[derive(Debug)]
pub enum BridgeTxError {
    BridgeError,
}

impl Display for BridgeTxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        <BridgeTxError as Debug>::fmt(self, f)
    }
}

impl std::error::Error for BridgeTxError {}

impl WireTx for BridgeTx {
    type Error = BridgeTxError;

    async fn send(&mut self, data: Vec<u8>) -> Result<(), Self::Error> {
        self.client
            .send_resp::<Host2BridgeEndpoint>(&ProxyMessage {
                serial: self.serial,
                msg: data,
            })
            .await
            .map_err(|_| BridgeTxError::BridgeError)?
            .map_err(|_| BridgeTxError::BridgeError)
    }
}

#[derive(Debug)]
pub enum BridgeRxError {
    BridgeError,
}

impl Display for BridgeRxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        <BridgeRxError as Debug>::fmt(self, f)
    }
}

impl std::error::Error for BridgeRxError {}

impl WireRx for BridgeRx {
    type Error = BridgeRxError;

    async fn receive(&mut self) -> Result<Vec<u8>, Self::Error> {
        loop {
            select! {
                table = self.table_sub.recv() => {
                    let Ok(table) = table else {
                        tracing::warn!("Table sub closed, stopping bridge receiver");
                        return Err(BridgeRxError::BridgeError);
                    };
                    if !table.sers.contains(&self.serial) {
                        tracing::info!("Device removed from bridge table, stopping bridge receiver");
                        return Err(BridgeRxError::BridgeError);
                    }
                }
                msg = self.data_sub.recv() => {
                    let Ok(msg) = msg else {
                        tracing::warn!("Data sub closed, stopping bridge receiver");
                        return Err(BridgeRxError::BridgeError);
                    };
                    if msg.serial != self.serial {
                        continue;
                    }
                    tracing::info!("Got message via bridge: {}", msg.msg.len());
                    return Ok(msg.msg);
                }
            }
        }
    }
}
