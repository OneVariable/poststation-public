pub mod api;
pub mod app;
pub mod bridging;
pub mod cli;
pub mod concierge;
pub mod config;
pub mod connections;
pub mod state;
pub mod stopper;
pub mod tls;
pub mod tracing;
pub mod ui;

pub static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
});

use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::LazyLock,
    time::Duration,
};

use chrono::{DateTime, Local, Utc};
use postcard_dyn::Value;
use postcard_rpc::Key;
use postcard_schema::Schema;
use serde::{Deserialize, Serialize};
use tokio::{runtime::Runtime, time::interval};
use uuid::Uuid;

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord, Schema)]
pub enum ConnectionState {
    Disconnected,
    Connected,
}

#[derive(Debug, Hash, PartialEq, Eq, Clone, Serialize, Deserialize, Schema)]
pub struct DeviceInfo {
    usb_serial_number: Option<String>,
    usb_manufacturer: Option<String>,
    usb_product: Option<String>,
}

#[derive(Debug)]
pub struct LogEntry {
    msg: String,
    id: Uuid,
}

impl<A: AsRef<str>> From<A> for LogEntry {
    fn from(value: A) -> Self {
        let value = value.as_ref();
        Self::new(value)
    }
}

impl LogEntry {
    pub fn new(msg: &str) -> Self {
        Self {
            msg: msg.to_string(),
            id: Uuid::now_v7(),
        }
    }

    pub fn time_local(&self) -> DateTime<Local> {
        let ts = self.id.get_timestamp().unwrap();
        let (a, b) = ts.to_unix();
        DateTime::from_timestamp(a as i64, b).unwrap().into()
    }
}

#[derive(Debug)]
pub struct TopicEntry {
    pub path: String,
    pub key: Key,
    pub msg: Value,
    pub time: DateTime<Utc>,
}

pub fn id_to_time(id: Uuid) -> DateTime<Local> {
    let ts = id.get_timestamp().unwrap();
    let (a, b) = ts.to_unix();
    DateTime::from_timestamp(a as i64, b).unwrap().into()
}

fn get_local_ips() -> Vec<IpAddr> {
    let Ok(addrs) = local_ip_address::list_afinet_netifas() else {
        // If we can't get network interfaces, default to localhosts
        println!("Error getting network interfaces!");
        return vec![
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ];
    };
    addrs
        .into_iter()
        .filter_map(|(_name, addr)| {
            match addr {
                v4 @ IpAddr::V4(_) => Some(v4),
                IpAddr::V6(ipv6_addr) => {
                    // Filter out link-local addresses
                    //
                    // basically `IpAddrV6::is_unicast_link_local`, which isn't stable
                    if ipv6_addr.segments()[0] & 0xffc0 == 0xfe80 {
                        None
                    } else {
                        Some(IpAddr::V6(ipv6_addr))
                    }
                }
            }
        })
        .collect()
}

async fn wait_ip_change(current: &HashSet<IpAddr>, ival: Duration) -> HashSet<IpAddr> {
    let mut ticker = interval(ival);
    loop {
        ticker.tick().await;
        let new_set = get_local_ips().into_iter().collect::<HashSet<_>>();
        if &new_set != current {
            return new_set;
        }
    }
}
