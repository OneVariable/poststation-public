use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use dropshot::{
    channel, endpoint, ApiDescription, ConfigDropshot, ConfigLogging, ConfigLoggingLevel,
    ConfigTls, HttpCodedResponse, HttpError, HttpResponseHeaders, HttpResponseOk,
    HttpResponseUpdatedNoContent, Path, Query, RequestContext, ServerBuilder, TypedBody,
    WebsocketChannelResult, WebsocketConnection, WebsocketConnectionRaw,
};
use futures::SinkExt;
use http::header::HeaderValue;
use postcard_rpc::{
    header::{VarHeader, VarKey, VarSeq},
    host_client::{HostErr, IoClosed, RawMultiSubscription, RpcFrame},
    standard_icd::ERROR_KEY,
    Key,
};
use postcard_schema::schema::owned::OwnedNamedType;
use poststation_api_icd::rest;
use rcgen::SanType;
use rustls::ServerConfig;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::{select, time::sleep};
use tokio_tungstenite::tungstenite::{protocol::Role, Message};
use uuid::Uuid;

use crate::{
    config::internal::{HttpSocket, Listener},
    get_local_ips,
    state::{state_types::Serial64, Devices},
    tls::generate_leaf_cert,
    wait_ip_change, ConnectionState,
};

#[derive(Clone)]
pub struct Context {
    devices: Arc<Devices>,
    unsafe_inhibit_cors: bool,
}

impl Context {
    pub fn new(devices: Arc<Devices>, unsafe_inhibit_cors: bool) -> Self {
        Self {
            devices,
            unsafe_inhibit_cors,
        }
    }

    fn maybe_decors_post_options<T: HttpCodedResponse>(&self, t: T) -> HttpResponseHeaders<T> {
        let mut resp = HttpResponseHeaders::new_unnamed(t);
        let hdrs = resp.headers_mut();
        if self.unsafe_inhibit_cors {
            hdrs.insert("Access-Control-Allow-Origin", HeaderValue::from_static("*"));
            hdrs.insert(
                "Access-Control-Allow-Methods",
                HeaderValue::from_static("POST, OPTIONS"),
            );
            hdrs.insert("Access-Control-Allow-Headers", HeaderValue::from_static("Accept-Encoding, Connection, Host, Origin, Referer, Sec-Fetch-Dest, Sec-Fetch-Mode, Sec-Fetch-Site, User-Agent, Content-Type"));
            hdrs.insert("Access-Control-Max-Age", HeaderValue::from_static("86400"));
        }
        resp
    }

    fn maybe_decors_get_options<T: HttpCodedResponse>(&self, t: T) -> HttpResponseHeaders<T> {
        let mut resp = HttpResponseHeaders::new_unnamed(t);
        let hdrs = resp.headers_mut();
        if self.unsafe_inhibit_cors {
            hdrs.insert("Access-Control-Allow-Origin", HeaderValue::from_static("*"));
            hdrs.insert(
                "Access-Control-Allow-Methods",
                HeaderValue::from_static("GET, OPTIONS"),
            );
            hdrs.insert("Access-Control-Allow-Headers", HeaderValue::from_static("Accept-Encoding, Connection, Host, Origin, Referer, Sec-Fetch-Dest, Sec-Fetch-Mode, Sec-Fetch-Site, User-Agent, Content-Type"));
            hdrs.insert("Access-Control-Max-Age", HeaderValue::from_static("86400"));
        }
        resp
    }

    fn maybe_decors_err(&self, mut t: dropshot::HttpError) -> dropshot::HttpError {
        let hdrs = t.headers_mut();
        if self.unsafe_inhibit_cors {
            hdrs.insert("Access-Control-Allow-Origin", HeaderValue::from_static("*"));
        }
        t
    }

    fn maybe_decors_resp<T: HttpCodedResponse>(&self, t: T) -> HttpResponseHeaders<T> {
        let mut resp = HttpResponseHeaders::new_unnamed(t);
        let hdrs = resp.headers_mut();
        if self.unsafe_inhibit_cors {
            hdrs.insert("Access-Control-Allow-Origin", HeaderValue::from_static("*"));
        }
        resp
    }

    fn bail(&self, s: &str) -> HttpError {
        self.maybe_decors_err(HttpError::for_bad_request(None, s.into()))
    }
}

#[derive(Serialize, Deserialize, JsonSchema)]
pub struct DemoIn {
    hello: String,
}

#[derive(Serialize, Deserialize, JsonSchema)]
pub struct DemoOut {
    goodbye: String,
    count: u64,
}

pub async fn serve(config: HttpSocket, devices: Arc<Devices>) {
    let setup = || {
        let mut api = ApiDescription::new();
        api.register(handle_get_devices).unwrap();
        api.register(handle_get_schemas).unwrap();
        api.register(handle_get_logs).unwrap();
        api.register(handle_get_logs_range).unwrap();
        api.register(handle_get_topics).unwrap();
        api.register(handle_proxy).unwrap();
        api.register(handle_publish).unwrap();
        api.register(handle_listen).unwrap();

        if config.unsafe_inhibit_cors {
            api.register(handle_get_devices_options).unwrap();
            api.register(handle_get_schemas_options).unwrap();
            api.register(handle_get_logs_options).unwrap();
            api.register(handle_get_logs_range_options).unwrap();
            api.register(handle_get_topics_options).unwrap();
            api.register(handle_proxy_options).unwrap();
            api.register(handle_publish_options).unwrap();
            api.register(handle_listen_options).unwrap();
        }

        let config_logging = ConfigLogging::StderrTerminal {
            level: ConfigLoggingLevel::Critical,
        };
        let log = config_logging.to_logger("rest-api").unwrap();
        (api, log)
    };

    let ctxt = Context::new(devices.clone(), config.unsafe_inhibit_cors);
    let addr = match config.listener {
        Listener::LocalOnly { port } => SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
        Listener::Global { socket_addr } => socket_addr,
    };

    match config.security {
        crate::config::internal::Security::Insecure => {
            let (api, log) = setup();

            let server = ServerBuilder::new(api, ctxt, log)
                .config(ConfigDropshot {
                    bind_address: addr,
                    ..ConfigDropshot::default()
                })
                .start()
                .unwrap();

            let _ = server.await;
        }

        crate::config::internal::Security::TlsSelfSigned => {
            let (_pem, ca_cert, ca_key) = devices.check_create_certs();
            let mut addrs = get_local_ips().into_iter().collect::<HashSet<_>>();
            let mut first = true;
            loop {
                if !first {
                    // Wait for the old dropshot server to close
                    //
                    // TODO: Not this
                    sleep(Duration::from_secs(3)).await;
                }
                first = false;
                tracing::debug!(?addrs, "Serving API on these addresses");
                let sans = addrs
                    .iter()
                    .cloned()
                    .map(SanType::IpAddress)
                    .collect::<Vec<_>>();

                // Create a new ephemeral (in memory only) certificate to use. It has
                // SANs for each of our public IPs.
                //
                // Leaf cert
                //
                let (cert, key) =
                    generate_leaf_cert("Poststation REST API", sans, &ca_cert, &ca_key);

                let config = ServerConfig::builder()
                    .with_no_client_auth()
                    .with_single_cert(vec![cert], key)
                    .unwrap();

                let (api, log) = setup();
                let server = ServerBuilder::new(api, ctxt.clone(), log)
                    .config(ConfigDropshot {
                        bind_address: addr,
                        ..ConfigDropshot::default()
                    })
                    .tls(Some(ConfigTls::Dynamic(config)))
                    .start()
                    .unwrap();

                tracing::info!("Listening...");
                let listen_fut = async {
                    let _ = server.await;
                };

                // Listen until our set of IP addresses change, then regenerate the
                // cert with the new list of SANs
                select! {
                    new_addrs = wait_ip_change(&addrs, Duration::from_secs(3)) => {
                        tracing::info!("IP addr change!");
                        addrs = new_addrs;
                    }
                    _ = listen_fut => {
                        tracing::info!("Done I guess?");
                        break;
                    }
                }
            }
        }
    }
}

#[endpoint(method = OPTIONS, path = "/api/devices")]
async fn handle_get_devices_options(
    rqctx: RequestContext<Context>,
) -> Result<HttpResponseHeaders<HttpResponseUpdatedNoContent>, HttpError> {
    Ok(rqctx
        .server
        .private
        .maybe_decors_get_options(HttpResponseUpdatedNoContent()))
}

/// # Example Request
///
/// ```sh
/// curl http://localhost:4444/api/devices -q -H "Accept: application/json"
/// ```
///
/// ```json
/// [
///   {
///     "serial": "3836363937050630",
///     "name": "XRAY-013",
///     "is_connected": false,
///     "manufacturer": "OneVariable",
///     "product": "poststation-pico"
///   },
///   {
///     "serial": "6E43B25479AC185C",
///     "name": "YACHTY-312",
///     "is_connected": true,
///     "manufacturer": "Simulator",
///     "product": "Product"
///   },
/// ]
/// ```
#[endpoint(method = GET, path = "/api/devices")]
async fn handle_get_devices(
    rqctx: RequestContext<Context>,
) -> Result<HttpResponseHeaders<HttpResponseOk<Vec<rest::DeviceData>>>, HttpError> {
    let context = rqctx.context();

    let res = context
        .devices
        .all_devices()
        .into_iter()
        .map(|d| rest::DeviceData {
            serial: format!("{:016X}", u64::from(d.0)),
            name: d.1.name.trim().to_string(),
            is_connected: d.1.connected == ConnectionState::Connected,
            manufacturer: d.1.info.usb_manufacturer,
            product: d.1.info.usb_product,
        })
        .collect();

    Ok(rqctx.server.private.maybe_decors_resp(HttpResponseOk(res)))
}

#[derive(Deserialize, JsonSchema)]
struct DevIdParams {
    devid: String,
}

#[endpoint(method = OPTIONS, path = "/api/devices/{devid}/schemas")]
async fn handle_get_schemas_options(
    rqctx: RequestContext<Context>,
    _path_params: Path<DevIdParams>,
) -> Result<HttpResponseHeaders<HttpResponseUpdatedNoContent>, HttpError> {
    Ok(rqctx
        .server
        .private
        .maybe_decors_get_options(HttpResponseUpdatedNoContent()))
}

/// # Example
///
/// ```sh
///  curl http://localhost:4444/api/devices/CA9FF06E058FF9A6/schemas -q -H "Accept: application/json"
/// ```
///
/// Output: <https://gist.github.com/jamesmunns/0a533d8ed8ffbbc34c282da848a162fd>
#[endpoint(method = GET, path = "/api/devices/{devid}/schemas")]
async fn handle_get_schemas(
    rqctx: RequestContext<Context>,
    path_params: Path<DevIdParams>,
) -> Result<HttpResponseHeaders<HttpResponseOk<rest::foreign::SchemaReport>>, HttpError> {
    let path_params = path_params.into_inner();
    let Ok(devid) = u64::from_str_radix(&path_params.devid, 16) else {
        return Err(rqctx.server.private.bail("Bad device ID"));
    };
    let context = rqctx.context();

    let Some(device) = context.devices.get_device(devid.into()) else {
        return Err(rqctx.server.private.bail("Unknown device ID"));
    };
    Ok(rqctx
        .server
        .private
        .maybe_decors_resp(HttpResponseOk(device.schema.into())))
}

#[endpoint(method = OPTIONS, path = "/api/devices/{devid}/logs")]
async fn handle_get_logs_options(
    rqctx: RequestContext<Context>,
    _path_params: Path<DevIdParams>,
) -> Result<HttpResponseHeaders<HttpResponseUpdatedNoContent>, HttpError> {
    Ok(rqctx
        .server
        .private
        .maybe_decors_get_options(HttpResponseUpdatedNoContent()))
}

/// # Example
///
/// ```sh
/// curl 'http://localhost:4444/api/devices/3836363937050630/logs?serial=3836363937050630&count=2' \
/// -q -H "Accept: application/json"
/// ```
///
/// ```json
/// [
///   {
///     "uuidv7": "01936033-6231-71f2-9200-49361527b270",
///     "msg": "Uptime: Duration { ticks: 1347000000 } freq: 125000000"
///   },
///   {
///     "uuidv7": "01936033-6de8-7db0-8a7c-00563efac872",
///     "msg": "Uptime: Duration { ticks: 1350000000 } freq: 125000000"
///   }
/// ]
/// ```
#[endpoint(method = GET, path = "/api/devices/{devid}/logs")]
async fn handle_get_logs(
    rqctx: RequestContext<Context>,
    path_params: Path<DevIdParams>,
    query_params: Query<rest::LogRequest>,
) -> Result<HttpResponseHeaders<HttpResponseOk<Vec<rest::Log>>>, HttpError> {
    let context = rqctx.context();
    let path_params = path_params.into_inner();
    let query_params = query_params.into_inner();
    let Ok(devid) = u64::from_str_radix(&path_params.devid, 16) else {
        return Err(rqctx.server.private.bail("Bad device ID"));
    };
    let serial = devid.into();

    // check if the device exists
    let Some(_device) = context.devices.get_device(devid.into()) else {
        return Err(rqctx.server.private.bail("Unknown device ID"));
    };

    let logs = context
        .devices
        .most_recent_logs(serial, query_params.count.try_into().unwrap())
        .into_iter()
        .rev()
        .map(|(k, v)| rest::Log {
            uuidv7: k.id,
            msg: v,
        })
        .collect();
    Ok(rqctx.server.private.maybe_decors_resp(HttpResponseOk(logs)))
}

#[endpoint(method = OPTIONS, path = "/api/devices/{devid}/logs/range")]
async fn handle_get_logs_range_options(
    rqctx: RequestContext<Context>,
    _path_params: Path<DevIdParams>,
) -> Result<HttpResponseHeaders<HttpResponseUpdatedNoContent>, HttpError> {
    Ok(rqctx
        .server
        .private
        .maybe_decors_get_options(HttpResponseUpdatedNoContent()))
}

/// # Example
///
/// ```sh
/// curl 'http://localhost:4444/api/devices/3836363937050630/logs/range?serial=3836363937050630&count=4&uuid=01936032-e149-7e92-b4ca-f7e8a30e11cb&direction=After' \
///   -q -H "Accept: application/json" | jq
/// ```
///
/// ```json
/// [
///   {
///     "uuidv7": "01936033-1029-7e32-8b45-dc4595c98ee8",
///     "msg": "Uptime: Duration { ticks: 1326000000 } freq: 125000000"
///   },
///   {
///     "uuidv7": "01936033-0471-7912-9eaa-f3db32a47387",
///     "msg": "Uptime: Duration { ticks: 1323000000 } freq: 125000000"
///   },
///   {
///     "uuidv7": "01936032-f8b9-78e1-929e-99051b2bba64",
///     "msg": "Uptime: Duration { ticks: 1320000000 } freq: 125000000"
///   },
///   {
///     "uuidv7": "01936032-ed01-7ca0-99ad-f9ccac6c7e22",
///     "msg": "Uptime: Duration { ticks: 1317000000 } freq: 125000000"
///   }
/// ]
/// ```
///
/// ```sh
/// curl 'http://localhost:4444/api/devices/3836363937050630/logs/range?serial=3836363937050630&count=4&unix_ms_ts=1732485767497&direction=After' \
/// -q -H "Accept: application/json" | jq
///
/// ```json
/// [
///   {
///     "uuidv7": "01936033-0471-7912-9eaa-f3db32a47387",
///     "msg": "Uptime: Duration { ticks: 1323000000 } freq: 125000000"
///   },
///   {
///     "uuidv7": "01936032-f8b9-78e1-929e-99051b2bba64",
///     "msg": "Uptime: Duration { ticks: 1320000000 } freq: 125000000"
///   },
///   {
///     "uuidv7": "01936032-ed01-7ca0-99ad-f9ccac6c7e22",
///     "msg": "Uptime: Duration { ticks: 1317000000 } freq: 125000000"
///   },
///   {
///     "uuidv7": "01936032-e149-7e92-b4ca-f7e8a30e11cb",
///     "msg": "Uptime: Duration { ticks: 1314000000 } freq: 125000000"
///   }
/// ]
/// ```
#[endpoint(method = GET, path = "/api/devices/{devid}/logs/range")]
async fn handle_get_logs_range(
    rqctx: RequestContext<Context>,
    path_params: Path<DevIdParams>,
    query_params: Query<rest::LogRangeRequest>,
) -> Result<HttpResponseHeaders<HttpResponseOk<Vec<rest::Log>>>, HttpError> {
    let context = rqctx.context();
    let path_params = path_params.into_inner();
    let query_params = query_params.into_inner();
    let Ok(devid) = u64::from_str_radix(&path_params.devid, 16) else {
        return Err(rqctx.server.private.bail("Bad device ID"));
    };
    let serial: Serial64 = devid.into();

    // check if the device exists
    let Some(_device) = context.devices.get_device(devid.into()) else {
        return Err(rqctx.server.private.bail("Unknown device ID"));
    };

    use poststation_api_icd as icd;
    let anchor = match (query_params.uuid, query_params.unix_ms_ts) {
        (None, None) => {
            return Err(rqctx
                .server
                .private
                .bail("must provide 'uuid' or 'unix_ms_ts'"));
        }
        (Some(a), None) => icd::postsock::Anchor::Uuid(a.into()),
        (None, Some(b)) => icd::postsock::Anchor::UnixMsTs(b),
        (Some(_a), Some(_b)) => {
            return Err(rqctx
                .server
                .private
                .bail("must provide ONLY ONE of 'uuid' or 'unix_ms_ts'"));
        }
    };
    let direction = match query_params.direction {
        icd::rest::Direction::Before => icd::postsock::Direction::Before,
        icd::rest::Direction::After => icd::postsock::Direction::After,
    };

    let logs = context
        .devices
        .anchored_logs(serial, anchor, direction, query_params.count as usize)
        .into_iter()
        .rev()
        .map(|(k, v)| rest::Log {
            uuidv7: k.id,
            msg: v,
        })
        .collect();
    Ok(rqctx.server.private.maybe_decors_resp(HttpResponseOk(logs)))
}

#[endpoint(method = OPTIONS, path = "/api/devices/{devid}/topics")]
async fn handle_get_topics_options(
    rqctx: RequestContext<Context>,
    _path_params: Path<DevIdParams>,
) -> Result<HttpResponseHeaders<HttpResponseUpdatedNoContent>, HttpError> {
    Ok(rqctx
        .server
        .private
        .maybe_decors_get_options(HttpResponseUpdatedNoContent()))
}

/// # Example
///
/// ```sh
/// curl 'http://localhost:4444/api/devices/CA9FF06E058FF9A6/topics?path=simulator/temperature&key=583A352440D70716&count=3' \
///     -H "Accept: application/json"
/// ```
///
/// ```json
/// [
///   {
///     "uuidv7": "01938dff-2bad-7ae1-9e3f-0ce6e2805ec0",
///     "msg": {
///       "temp": 3207.5660993151787
///     }
///   },
///   {
///     "uuidv7": "01938dff-2da1-7301-9654-7e3d338cf1eb",
///     "msg": {
///       "temp": 3210.7076919687684
///     }
///   },
///   {
///     "uuidv7": "01938dff-2f95-7b22-b71b-16dcd0c34f5a",
///     "msg": {
///       "temp": 3213.8492846223585
///     }
///   }
/// ]
/// ```
#[endpoint(method = GET, path = "/api/devices/{devid}/topics")]
async fn handle_get_topics(
    rqctx: RequestContext<Context>,
    path_params: Path<DevIdParams>,
    query_params: Query<rest::TopicRequest>,
) -> Result<HttpResponseHeaders<HttpResponseOk<Vec<rest::TopicMsg>>>, HttpError> {
    let context = rqctx.context();
    let path_params = path_params.into_inner();
    let query_params = query_params.into_inner();
    let Ok(devid) = u64::from_str_radix(&path_params.devid, 16) else {
        return Err(rqctx.server.private.bail("Bad device ID"));
    };
    let serial = devid.into();

    // check if the device exists
    let Some(device) = context.devices.get_device(devid.into()) else {
        return Err(rqctx.server.private.bail("Unknown device ID"));
    };

    let path = query_params.path;
    let Ok(key) = Key::try_from(query_params.key) else {
        return Err(rqctx.server.private.bail("Invalid Key"));
    };

    let topics = context
        .devices
        .most_recent_topics_out_by_path_key(
            serial,
            &path,
            key,
            query_params.count.try_into().unwrap(),
        )
        .into_iter()
        .rev()
        .collect::<Vec<_>>();

    let mut json_topics = Vec::with_capacity(topics.len());
    for (tkey, message) in topics {
        let Some(schema) = device
            .schema
            .topics_out
            .iter()
            .find(|tr| tr.path == path && tr.key == key)
        else {
            continue;
        };
        let Ok(msg) = postcard_dyn::from_slice_dyn(&schema.ty, &message) else {
            continue;
        };
        json_topics.push(rest::TopicMsg {
            msg,
            uuidv7: tkey.id,
        });
    }

    Ok(rqctx
        .server
        .private
        .maybe_decors_resp(HttpResponseOk(json_topics)))
}

#[endpoint(method = OPTIONS, path = "/api/devices/{devid}/proxy")]
async fn handle_proxy_options(
    rqctx: RequestContext<Context>,
    _path_params: Path<DevIdParams>,
) -> Result<HttpResponseHeaders<HttpResponseUpdatedNoContent>, HttpError> {
    Ok(rqctx
        .server
        .private
        .maybe_decors_post_options(HttpResponseUpdatedNoContent()))
}

/// # Example
///
/// ```sh
/// curl \
///     -X POST \
///     -H 'Content-Type: application/json' \
///     -H "Accept: application/json" \
///     'http://localhost:4444/api/devices/CA9FF06E058FF9A6/proxy' \
///     -d '{
///         "path": "postcard-rpc/ping",
///         "req_key": "E8EDEF24F26C7C91",
///         "resp_key": "E8EDEF24F26C7C91",
///         "seq_no": 0,
///         "body": 123
///     }'
/// ```
///
/// ```json
/// {
///   "resp_key": "E8EDEF24F26C7C91",
///   "seq_no": 0,
///   "body": 123
/// }
/// ```
#[endpoint(method = POST, path = "/api/devices/{devid}/proxy")]
async fn handle_proxy(
    rqctx: RequestContext<Context>,
    path_params: Path<DevIdParams>,
    body: TypedBody<rest::ProxyRequest>,
) -> Result<HttpResponseHeaders<HttpResponseOk<rest::ProxyResponseOk>>, HttpError> {
    // TODO: put requests and responses in the db somehow?
    let context = rqctx.context();
    let path_params = path_params.into_inner();
    let body = body.into_inner();
    let Ok(devid) = u64::from_str_radix(&path_params.devid, 16) else {
        return Err(rqctx.server.private.bail("Bad device ID"));
    };
    let Ok(req_key) = Key::try_from(body.req_key) else {
        return Err(rqctx.server.private.bail("Bad request key"));
    };
    let Ok(resp_key) = Key::try_from(body.resp_key) else {
        return Err(rqctx.server.private.bail("Bad response key"));
    };

    // check if the device exists
    let Some(device) = context.devices.get_device(devid.into()) else {
        return Err(rqctx.server.private.bail("Unknown device ID"));
    };

    let Some(schema) = device
        .schema
        .endpoints
        .iter()
        .find(|s| (s.path == body.path) && (s.req_key == req_key) && (s.resp_key == resp_key))
    else {
        return Err(rqctx.server.private.bail("Endpoint not found"));
    };

    // is the message well formed?
    let Ok(msg) = postcard_dyn::to_stdvec_dyn(&schema.req_ty, &body.body) else {
        return Err(rqctx.server.private.bail("Malformed request body"));
    };

    let Some(conn) = context.devices.get_conn(devid).await else {
        return Err(rqctx.server.private.bail("Connection not found"));
    };

    let pair_id = Uuid::now_v7();

    context.devices.record_endpoint(
        device.serial,
        pair_id,
        schema.path.clone(),
        schema.req_key,
        body.seq_no,
        msg.clone(),
    );

    let seq_no = match body.seq_no.leading_zeros() {
        0..16 => VarSeq::Seq4(body.seq_no),
        16..24 => VarSeq::Seq2(body.seq_no as u16),
        _ => VarSeq::Seq1(body.seq_no as u8),
    };

    // make the request
    let rqst = RpcFrame {
        header: VarHeader {
            key: VarKey::Key8(req_key),
            seq_no,
        },
        body: msg,
    };
    let res = conn.send_resp_raw(rqst, resp_key).await;
    match res {
        Ok(x) => {
            if x.header.key != VarKey::Key8(resp_key) {
                todo!()
            }
            if x.header.seq_no != seq_no {
                todo!()
            }
            let Ok(msg_json) = postcard_dyn::from_slice_dyn(&schema.resp_ty, &x.body) else {
                return Err(rqctx.server.private.bail("Malformed response"));
            };

            // TODO: validate response?
            context.devices.record_endpoint(
                device.serial,
                pair_id,
                schema.path.clone(),
                resp_key,
                body.seq_no,
                x.body.clone(),
            );

            Ok(rqctx
                .server
                .private
                .maybe_decors_resp(HttpResponseOk(rest::ProxyResponseOk {
                    resp_key: resp_key.into(),
                    seq_no: body.seq_no,
                    body: msg_json,
                })))
        }
        Err(e) => match e {
            HostErr::Wire(e) => {
                context.devices.record_endpoint(
                    device.serial,
                    pair_id,
                    schema.path.clone(),
                    ERROR_KEY,
                    body.seq_no,
                    postcard::to_stdvec(&e).unwrap(),
                );
                let ebody = if let Ok(msg) = serde_json::to_string(&e) {
                    msg
                } else {
                    "(failed to encode data)".to_string()
                };
                Err(rqctx.server.private.bail(&format!(
                    "WireError: response key: {:?}, sequence number: {}, response: {}",
                    rest::foreign::Key::from(ERROR_KEY),
                    body.seq_no,
                    ebody
                )))
            }
            HostErr::BadResponse => Err(rqctx.server.private.bail("Bad Response")),
            HostErr::Postcard(error) => Err(rqctx
                .server
                .private
                .bail(&format!("Postcard error: {error:?}"))),
            HostErr::Closed => Err(rqctx.server.private.bail("Connection Closed")),
        },
    }
}

#[endpoint(method = OPTIONS, path = "/api/devices/{devid}/publish")]
async fn handle_publish_options(
    rqctx: RequestContext<Context>,
    _path_params: Path<DevIdParams>,
) -> Result<HttpResponseHeaders<HttpResponseUpdatedNoContent>, HttpError> {
    Ok(rqctx
        .server
        .private
        .maybe_decors_post_options(HttpResponseUpdatedNoContent()))
}

/// EXAMPLE TODO (simulator doesn't support incoming publish messages yet)
#[endpoint(method = POST, path = "/api/devices/{devid}/publish")]
async fn handle_publish(
    rqctx: RequestContext<Context>,
    path_params: Path<DevIdParams>,
    body: TypedBody<rest::PublishRequest>,
) -> Result<HttpResponseHeaders<HttpResponseOk<()>>, HttpError> {
    // TODO: put requests and responses in the db somehow?
    let context = rqctx.context();
    let path_params = path_params.into_inner();
    let body = body.into_inner();
    let Ok(devid) = u64::from_str_radix(&path_params.devid, 16) else {
        return Err(rqctx.server.private.bail("Bad device ID"));
    };
    let Ok(topic_key) = Key::try_from(body.topic_key) else {
        return Err(rqctx.server.private.bail("Bad request key"));
    };

    // check if the device exists
    let Some(device) = context.devices.get_device(devid.into()) else {
        return Err(rqctx.server.private.bail("Unknown device ID"));
    };

    let Some(schema) = device
        .schema
        .topics_in
        .iter()
        .find(|s| (s.path == body.path) && (s.key == topic_key))
    else {
        return Err(rqctx.server.private.bail("Endpoint not found"));
    };

    // is the message well formed?
    let Ok(msg) = postcard_dyn::to_stdvec_dyn(&schema.ty, &body.body) else {
        return Err(rqctx.server.private.bail("Malformed request body"));
    };

    let Some(conn) = context.devices.get_conn(devid).await else {
        return Err(rqctx.server.private.bail("Connection not found"));
    };

    let publish_id = Uuid::now_v7();

    // TODO
    context
        .devices
        .record_topic_in(device.serial, publish_id, schema, msg.clone());

    let seq_no = match body.seq_no.leading_zeros() {
        0..16 => VarSeq::Seq4(body.seq_no),
        16..24 => VarSeq::Seq2(body.seq_no as u16),
        _ => VarSeq::Seq1(body.seq_no as u8),
    };

    // make the request
    let pbl = RpcFrame {
        header: VarHeader {
            key: VarKey::Key8(topic_key),
            seq_no,
        },
        body: msg,
    };
    let res = conn.publish_raw(pbl).await;
    match res {
        Ok(()) => Ok(rqctx.server.private.maybe_decors_resp(HttpResponseOk(()))),
        Err(IoClosed) => Err(rqctx.server.private.bail("Connection Closed")),
    }
}

#[endpoint(method = OPTIONS, path = "/api/devices/{devid}/listen")]
async fn handle_listen_options(
    rqctx: RequestContext<Context>,
    _path_params: Path<DevIdParams>,
) -> Result<HttpResponseHeaders<HttpResponseUpdatedNoContent>, HttpError> {
    Ok(rqctx
        .server
        .private
        .maybe_decors_get_options(HttpResponseUpdatedNoContent()))
}

/// # Example
///
/// ```sh
/// websocat "ws://localhost:4444/api/devices/CA9FF06E058FF9A6/listen?path=simulator/temperature&key=583A352440D70716" | jq
/// ```
///
/// ```json
/// {
///   "msg": {
///     "temp": 2726.9024233159403
///   },
///   "seq_no": 868
/// }
/// {
///   "msg": {
///     "temp": 2730.0440159695304
///   },
///   "seq_no": 869
/// }
/// {
///   "msg": {
///     "temp": 2733.18560862312
///   },
///   "seq_no": 870
/// }
/// ```
#[channel { protocol = WEBSOCKETS, path = "/api/devices/{devid}/listen" }]
async fn handle_listen(
    rqctx: RequestContext<Context>,
    path_params: Path<DevIdParams>,
    query_params: Query<rest::TopicStreamRequest>,
    upgraded: WebsocketConnection,
) -> WebsocketChannelResult {
    let rest::TopicStreamRequest { path, key } = query_params.into_inner();
    let context = rqctx.context();
    let path_params = path_params.into_inner();

    let Ok(devid) = u64::from_str_radix(&path_params.devid, 16) else {
        return Err(rqctx.server.private.bail("Bad device ID").into());
    };
    let Ok(key) = Key::try_from(key) else {
        return Err(rqctx.server.private.bail("Bad request key").into());
    };

    // Is this a device we know about?
    let Some(device) = context.devices.get_device(devid.into()) else {
        return Err(rqctx.server.private.bail("Unknown device").into());
    };

    let Some(schema) = device
        .schema
        .topics_out
        .iter()
        .find(|s| (s.path == path) && (s.key == key))
        .cloned()
    else {
        return Err(rqctx.server.private.bail("Unknown topic").into());
    };

    let Some(conn) = context.devices.get_conn(devid).await else {
        return Err(rqctx.server.private.bail("Device Disconnected").into());
    };

    let Ok(sub) = conn.subscribe_multi_raw(key, 64).await else {
        return Err(rqctx.server.private.bail("Device Disconnected").into());
    };

    let ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
        upgraded.into_inner(),
        Role::Server,
        None,
    )
    .await;

    subscrobbler(sub, ws, schema.ty).await;

    Ok(())
}

async fn subscrobbler(
    mut sub: RawMultiSubscription,
    mut ws: tokio_tungstenite::WebSocketStream<WebsocketConnectionRaw>,
    schema: OwnedNamedType,
) {
    loop {
        let Ok(msg) = sub.recv().await else {
            return;
        };
        let RpcFrame { header, body } = msg;
        // deserialize from postcard
        let Ok(json_msg) = postcard_dyn::from_slice_dyn(&schema, &body) else {
            return;
        };

        let seq_no = match header.seq_no {
            VarSeq::Seq1(a) => a as u32,
            VarSeq::Seq2(b) => b as u32,
            VarSeq::Seq4(c) => c,
        };

        let msg: Vec<u8> = json!({ "seq_no": seq_no, "msg": json_msg })
            .to_string()
            .into();
        let msg = Message::Binary(msg);
        if ws.send(msg).await.is_err() {
            return;
        }
    }
}
