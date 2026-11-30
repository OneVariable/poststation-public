use std::{sync::Arc, time::Duration};

use postcard_rpc::{
    host_client::HostClient,
    standard_icd::{PingEndpoint, WireError, ERROR_PATH},
};
use tokio::time::{interval, timeout};
use uuid::Uuid;

use crate::{
    concierge::{ManageData, ManageSender},
    state::Devices,
    DeviceInfo,
};

pub async fn device_manager(devices: Arc<Devices>, manageq: ManageSender) {
    let mut ival = interval(Duration::from_millis(2000));
    loop {
        ival.tick().await;

        let new_devs = find_new_devices(&devices).await;
        for NewDevice {
            info,
            client,
            observed_id,
        } in new_devs
        {
            if manageq
                .send(ManageData {
                    observed_id,
                    dinfo: info,
                    remote: client,
                })
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

struct NewDevice {
    info: DeviceInfo,
    client: HostClient<WireError>,
    observed_id: Uuid,
}

fn coarse_device_filter(info: &nusb::DeviceInfo) -> bool {
    info.interfaces().any(|intfc| {
        let pre_check =
            intfc.class() == 0xFF && intfc.subclass() == 0xCA && intfc.protocol() == 0x7D;

        pre_check
            && intfc
                .interface_string()
                .map(|s| s == "Poststation")
                .unwrap_or(true)
    })
}

fn device_match(d1: &nusb::DeviceInfo, d2: &nusb::DeviceInfo) -> bool {
    let bus_match = d1.bus_number() == d2.bus_number();
    let addr_match = d1.device_address() == d2.device_address();
    #[cfg(target_os = "macos")]
    let registry_match = d1.registry_entry_id() == d2.registry_entry_id();
    #[cfg(not(target_os = "macos"))]
    let registry_match = true;

    bus_match && addr_match && registry_match
}

async fn client_check(client: HostClient<WireError>) -> Option<HostClient<WireError>> {
    let ping = timeout(
        Duration::from_millis(500),
        client.send_resp::<PingEndpoint>(&42),
    )
    .await;

    match ping {
        Ok(Ok(42)) => Some(client),
        Ok(Ok(_)) => None,
        Ok(Err(_)) => None,
        Err(_) => None,
    }
}

async fn find_new_devices(devs: &Devices) -> Vec<NewDevice> {
    tracing::trace!("Searching for new devices...");
    let mut out = vec![];
    let devices = nusb::list_devices().unwrap();
    let devices = devices.filter(coarse_device_filter).collect::<Vec<_>>();

    for device in devices {
        let dinfo = DeviceInfo {
            usb_serial_number: device.serial_number().map(String::from),
            usb_manufacturer: device.manufacturer_string().map(String::from),
            usb_product: device.product_string().map(String::from),
        };
        let res = devs.register_observed(dinfo.clone());
        let Some(observed_id) = res else {
            continue;
        };

        let conn = HostClient::<WireError>::try_new_raw_nusb(
            |d| device_match(d, &device),
            ERROR_PATH,
            8,
            postcard_rpc::header::VarSeqKind::Seq4,
        );

        let Ok(client) = conn else {
            tracing::error!("Conn failed");
            devs.mark_disconnected(observed_id, None).await;
            // TODO: Ignoring devices
            continue;
        };

        let Some(client) = client_check(client).await else {
            tracing::error!("Check failed");
            devs.mark_disconnected(observed_id, None).await;
            // TODO: Ignoring devices
            continue;
        };

        out.push(NewDevice {
            info: dinfo,
            client,
            observed_id,
        });
    }

    if !out.is_empty() {
        tracing::info!("Found {} new devices", out.len());
    }
    out
}
