use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use postcard_rpc::{
    define_dispatch,
    header::{VarHeader, VarSeqKind},
    host_client::HostClient,
    server::Dispatch,
    standard_icd::WireError,
};
use rand::{seq::SliceRandom, thread_rng, Rng};
use tokio::{sync::mpsc, time::sleep};

use crate::{
    concierge::{ManageData, ManageSender},
    state::Devices,
    stopper, ConnectionState,
};

use postcard_rpc::host_client::test_channels as client;
use postcard_rpc::server::impls::test_channels::dispatch_impl::*;

struct Context {
    id: u64,
    stopper: Arc<OnceLock<Stopper>>,
}

use poststation_sim_icd::interface_tester::*;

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
        | EndpointTy                | kind      | handler               |
        | ----------                | ----      | -------               |
        | GetUniqueIdEndpoint       | blocking  | handle_unique_id      |
        | RebootToPicoBoot          | blocking  | handle_picoboot       |
        | InvertEndpoint            | blocking  | handle_invert         |
        | U8toI8Endpoint            | blocking  | handle_u8toi8         |
        | U16toI16Endpoint          | blocking  | handle_u16toi16       |
        | U32toI32Endpoint          | blocking  | handle_u32toi32       |
        | U64toI64Endpoint          | blocking  | handle_u64toi64       |
        | U128toI128Endpoint        | blocking  | handle_u128toi128     |
        | I8toU8Endpoint            | blocking  | handle_i8tou8         |
        | I16toU16Endpoint          | blocking  | handle_i16tou16       |
        | I32toU32Endpoint          | blocking  | handle_i32tou32       |
        | I64toU64Endpoint          | blocking  | handle_i64tou64       |
        | I128toU128Endpoint        | blocking  | handle_i128tou128     |
        | SineF32Endpoint           | blocking  | handle_sinef32        |
        | CosF64Endpoint            | blocking  | handle_cosf64         |
        | StringToLowerEndpoint     | blocking  | handle_stringtolower  |
        | OptionStrNumEndpoint      | blocking  | handle_optionstrnum   |
        | UnitEndpoint              | blocking  | handle_unit           |
        | UnitStructEndpoint        | blocking  | handle_unitstruct     |
        | NTStructSineEndpoint      | blocking  | handle_ntstructsine   |
        | SeqStrNumEndpoint         | blocking  | handle_seqstrnum      |
        | OneTupEchoEndpoint        | blocking  | handle_onetupecho     |
        | TwoTupEchoEndpoint        | blocking  | handle_twotupecho     |
        | ThreeTupEchoEndpoint      | blocking  | handle_threetupecho   |
        | OneTupSEchoEndpoint       | blocking  | handle_onetupsecho    |
        | TwoTupSEchoEndpoint       | blocking  | handle_twotupsecho    |
        | ThreeTupSEchoEndpoint     | blocking  | handle_threetupsecho  |
        | MapStrNumEndpoint         | blocking  | handle_mapstrnum      |
        | StructToSignedEndpoint    | blocking  | handle_structtosigned |
        | StructMathEndpoint        | blocking  | handle_structmath     |
        | EnumEchoEndpoint          | blocking  | handle_enumecho       |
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
    aos.set(stopper).map_err(drop).unwrap();
    stopper::spawn(async move {
        server.run().await;
    });

    client::new_from_channels(client_tx, client_rx, VarSeqKind::Seq1)
}

// | InvertEndpoint            | bool              | bool              | "simulator/invert"                |
fn handle_invert(_context: &mut Context, _hdr: VarHeader, req: bool) -> bool {
    !req
}

// | U8toI8Endpoint            | u8                | i8                | "simulator/convert/u8i8"          |
fn handle_u8toi8(_context: &mut Context, _hdr: VarHeader, req: u8) -> i8 {
    req as i8
}

// | U16toI16Endpoint          | u16               | i16               | "simulator/convert/u16i16"        |
fn handle_u16toi16(_context: &mut Context, _hdr: VarHeader, req: u16) -> i16 {
    req as i16
}

// | U32toI32Endpoint          | u32               | i32               | "simulator/convert/u32i32"        |
fn handle_u32toi32(_context: &mut Context, _hdr: VarHeader, req: u32) -> i32 {
    req as i32
}

// | U64toI64Endpoint          | u64               | i64               | "simulator/convert/u64i64"        |
fn handle_u64toi64(_context: &mut Context, _hdr: VarHeader, req: u64) -> i64 {
    req as i64
}

// | U128toI128Endpoint        | u128              | i128              | "simulator/convert/u128i128"      |
fn handle_u128toi128(_context: &mut Context, _hdr: VarHeader, req: u128) -> i128 {
    req as i128
}

// | I8toU8Endpoint            | i8                | u8                | "simulator/convert/i8u8"          |
fn handle_i8tou8(_context: &mut Context, _hdr: VarHeader, req: i8) -> u8 {
    req as u8
}

// | I16toU16Endpoint          | i16               | u16               | "simulator/convert/i16u16"        |
fn handle_i16tou16(_context: &mut Context, _hdr: VarHeader, req: i16) -> u16 {
    req as u16
}

// | I32toU32Endpoint          | i32               | u32               | "simulator/convert/i32u32"        |
fn handle_i32tou32(_context: &mut Context, _hdr: VarHeader, req: i32) -> u32 {
    req as u32
}

// | I64toU64Endpoint          | i64               | u64               | "simulator/convert/i64u64"        |
fn handle_i64tou64(_context: &mut Context, _hdr: VarHeader, req: i64) -> u64 {
    req as u64
}

// | I128toU128Endpoint        | i128              | u128              | "simulator/convert/i128u128"      |
fn handle_i128tou128(_context: &mut Context, _hdr: VarHeader, req: i128) -> u128 {
    req as u128
}

// | SineF32Endpoint           | f32               | f32               | "simulator/sine/f32"              |
fn handle_sinef32(_context: &mut Context, _hdr: VarHeader, req: f32) -> f32 {
    req.sin()
}

// | CosF64Endpoint            | f64               | f64               | "simulator/sine/f64"              |
fn handle_cosf64(_context: &mut Context, _hdr: VarHeader, req: f64) -> f64 {
    req.cos()
}

// | StringToLowerEndpoint     | String            | String            | "simulator/convert/lowercase"     |
fn handle_stringtolower(_context: &mut Context, _hdr: VarHeader, req: String) -> String {
    req.to_lowercase()
}

// | OptionStrNumEndpoint      | OptString         | OptNum            | "simulator/convert/optstrnum"     |
fn handle_optionstrnum(_context: &mut Context, _hdr: VarHeader, req: OptString) -> OptNum {
    let s = req?;
    let Ok(n) = s.parse::<f64>() else {
        return None;
    };
    Some(n)
}

// | UnitEndpoint              | ()                | ()                | "simulator/echo/unit"             |
fn handle_unit(_context: &mut Context, _hdr: VarHeader, _req: ()) {}

// | UnitStructEndpoint        | MyUnitStruct      | MyUnitStruct      | "simulator/echo/unitstruct"       |
fn handle_unitstruct(_context: &mut Context, _hdr: VarHeader, req: MyUnitStruct) -> MyUnitStruct {
    req
}

// | NTStructSineEndpoint      | MyNtStruct        | MyNtStruct        | "simulator/sine/nt"               |
fn handle_ntstructsine(_context: &mut Context, _hdr: VarHeader, req: MyNtStruct) -> MyNtStruct {
    MyNtStruct(req.0.sin())
}

// | SeqStrNumEndpoint         | VecString         | VecNum            | "simulator/convert/seqstrnum"     |
fn handle_seqstrnum(_context: &mut Context, _hdr: VarHeader, req: VecString) -> VecNum {
    req.into_iter().filter_map(|s| s.parse().ok()).collect()
}

// | OneTupEchoEndpoint        | OneTup            | OneTup            | "simulator/echo/onetup"           |
fn handle_onetupecho(_context: &mut Context, _hdr: VarHeader, req: OneTup) -> OneTup {
    req
}

// | TwoTupEchoEndpoint        | TwoTup            | TwoTup            | "simulator/echo/twotup"           |
fn handle_twotupecho(_context: &mut Context, _hdr: VarHeader, req: TwoTup) -> TwoTup {
    req
}

// | ThreeTupEchoEndpoint      | ThreeTup          | ThreeTup          | "simulator/echo/threetup"         |
fn handle_threetupecho(_context: &mut Context, _hdr: VarHeader, req: ThreeTup) -> ThreeTup {
    req
}

// | OneTupSEchoEndpoint       | OneTupStruct      | OneTupStruct      | "simulator/echo/onetupstruct"     |
fn handle_onetupsecho(_context: &mut Context, _hdr: VarHeader, req: OneTupStruct) -> OneTupStruct {
    req
}

// | TwoTupSEchoEndpoint       | TwoTupStruct      | TwoTupStruct      | "simulator/echo/twotupstruct"     |
fn handle_twotupsecho(_context: &mut Context, _hdr: VarHeader, req: TwoTupStruct) -> TwoTupStruct {
    req
}

// | ThreeTupSEchoEndpoint     | ThreeTupStruct    | ThreeTupStruct    | "simulator/echo/threetupstruct"   |
fn handle_threetupsecho(
    _context: &mut Context,
    _hdr: VarHeader,
    req: ThreeTupStruct,
) -> ThreeTupStruct {
    req
}

// | MapStrNumEndpoint         | StringNumMap      | StringStringMap   | "simulator/convert/mapstrnum"     |
fn handle_mapstrnum(_context: &mut Context, _hdr: VarHeader, req: StringNumMap) -> StringStringMap {
    req.into_iter().map(|(k, v)| (k, v.to_string())).collect()
}

// | StructToSignedEndpoint    | AlphaUnsigned     | AlphaSigned       | "simulator/convert/structutoi"    |
fn handle_structtosigned(
    _context: &mut Context,
    _hdr: VarHeader,
    req: AlphaUnsigned,
) -> AlphaSigned {
    AlphaSigned {
        a: req.a as _,
        b: req.b as _,
        c: req.c as _,
        d: req.d as _,
        e: req.e as _,
    }
}

// | StructMathEndpoint        | Beta              | Delta             | "simulator/math/struct"           |
fn handle_structmath(_context: &mut Context, _hdr: VarHeader, req: Beta) -> Delta {
    let Beta { in_left, in_right } = req;
    Delta {
        add_wrapping: AlphaUnsigned {
            a: in_left.a.wrapping_add(in_right.a),
            b: in_left.b.wrapping_add(in_right.b),
            c: in_left.c.wrapping_add(in_right.c),
            d: in_left.d.wrapping_add(in_right.d),
            e: in_left.e.wrapping_add(in_right.e),
        },
        any_add_outrange: {
            in_left.a.checked_add(in_right.a).is_none()
                || in_left.b.checked_add(in_right.b).is_none()
                || in_left.c.checked_add(in_right.c).is_none()
                || in_left.d.checked_add(in_right.d).is_none()
                || in_left.e.checked_add(in_right.e).is_none()
        },
        add_saturating: AlphaUnsigned {
            a: in_left.a.saturating_add(in_right.a),
            b: in_left.b.saturating_add(in_right.b),
            c: in_left.c.saturating_add(in_right.c),
            d: in_left.d.saturating_add(in_right.d),
            e: in_left.e.saturating_add(in_right.e),
        },
        sub_wrapping: AlphaUnsigned {
            a: in_left.a.wrapping_sub(in_right.a),
            b: in_left.b.wrapping_sub(in_right.b),
            c: in_left.c.wrapping_sub(in_right.c),
            d: in_left.d.wrapping_sub(in_right.d),
            e: in_left.e.wrapping_sub(in_right.e),
        },
        any_sub_outrange: {
            in_left.a.checked_sub(in_right.a).is_none()
                || in_left.b.checked_sub(in_right.b).is_none()
                || in_left.c.checked_sub(in_right.c).is_none()
                || in_left.d.checked_sub(in_right.d).is_none()
                || in_left.e.checked_sub(in_right.e).is_none()
        },
        sub_saturating: AlphaUnsigned {
            a: in_left.a.saturating_sub(in_right.a),
            b: in_left.b.saturating_sub(in_right.b),
            c: in_left.c.saturating_sub(in_right.c),
            d: in_left.d.saturating_sub(in_right.d),
            e: in_left.e.saturating_sub(in_right.e),
        },
    }
}

fn handle_enumecho(_context: &mut Context, _hdr: VarHeader, req: ExampleEnum) -> ExampleEnum {
    match req {
        ExampleEnum::UnitVariant => ExampleEnum::UnitVariant,
        ExampleEnum::NewtypeVariant(f) => ExampleEnum::NewtypeVariant(f.sin()),
        ExampleEnum::TupleVariant(a, b, c) => ExampleEnum::TupleVariant(!a, !b, c.to_uppercase()),
        ExampleEnum::StructVariant { alpha, beta } => ExampleEnum::StructVariant {
            alpha: !alpha,
            beta: !beta,
        },
    }
}

fn handle_unique_id(context: &mut Context, _hdr: VarHeader, _req: ()) -> u64 {
    context.id
}

fn handle_picoboot(context: &mut Context, _hdr: VarHeader, _req: ()) {
    context.stopper.get().unwrap().stop();
}

pub async fn device_manager(devices: Arc<Devices>, count: u8, manageq: ManageSender) {
    for _ in 0..count {
        sleep(Duration::from_millis(1234)).await;

        // Can we find an existing, unused device to pretend to be?
        let potential = devices
            .all_devices()
            .into_iter()
            .filter(|(_ser, info)| {
                info.connected == ConnectionState::Disconnected
                    && info.info.usb_manufacturer.as_deref() == Some("InterfaceTester")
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
                usb_manufacturer: Some("InterfaceTester".to_string()),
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
