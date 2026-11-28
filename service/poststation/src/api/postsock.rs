//! A socket interface, using postcard-rpc for transport

use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use crate::{
    config::internal::{Listener, SdkTcpSocket, Security},
    get_local_ips,
    state::Devices,
    stopper,
    tls::generate_leaf_cert,
    wait_ip_change, ConnectionState,
};
use postcard_rpc::{
    header::{VarHeader, VarKey, VarSeq},
    host_client::{
        HostErr, IoClosed, MultiSubRxError, RawMultiSubscription, RpcFrame, SchemaReport,
        TopicReport,
    },
    server::impls::test_channels::dispatch_impl::Stopper,
    standard_icd::{PingEndpoint, WireError, ERROR_KEY},
    Endpoint, Topic,
};
use poststation_api_icd::postsock::{
    DeviceData, GetDevicesEndpoint, GetLogsEndpoint, GetLogsRangeEndpoint, GetSchemasEndpoint,
    GetTopicsEndpoint, Log, LogRangeRequest, LogRequest, ProxyEndpoint, ProxyRequest,
    ProxyResponse, PublishEndpoint, PublishRequest, PublishResponse, StartStreamEndpoint,
    StopStreamEndpoint, SubscribeTopic, TopicMsg, TopicRequest, TopicStreamMsg, TopicStreamRequest,
    TopicStreamResult, Uuidv7,
};
use rcgen::SanType;
use rustls::ServerConfig;
use tokio::{
    io::{split, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf},
    net::TcpListener,
    select,
    sync::Mutex,
};
use tokio_rustls::TlsAcceptor;
use uuid::Uuid;

pub async fn serve(config: SdkTcpSocket, devices: Arc<Devices>) {
    let addr = match config.listener {
        Listener::LocalOnly { port } => SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
        Listener::Global { socket_addr } => socket_addr,
    };

    match config.security {
        Security::Insecure => {
            let listener = TcpListener::bind(addr).await.unwrap();

            while let Ok((socket, addr)) = listener.accept().await {
                tracing::info!(?addr, "Accepting connection");
                if socket.set_nodelay(true).is_err() {
                    tracing::warn!("Failed to set nodelay");
                    continue;
                }
                let (rd, wr) = split(socket);
                let wr = Arc::new(Mutex::new(wr));
                stopper::spawn(client_rx_worker(addr, rd, wr.clone(), devices.clone()));
            }
        }
        Security::TlsSelfSigned => {
            let (_pem, ca_cert, ca_key) = devices.check_create_certs();
            let mut addrs = get_local_ips().into_iter().collect::<HashSet<_>>();
            loop {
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
                    generate_leaf_cert("Poststation SDK API", sans, &ca_cert, &ca_key);

                let config = ServerConfig::builder()
                    .with_no_client_auth()
                    .with_single_cert(vec![cert], key)
                    .unwrap();

                // Create a new TLS/TCP acceptor using our ephemeral cert
                let acceptor = TlsAcceptor::from(Arc::new(config));
                let listener = TcpListener::bind(addr).await.unwrap();

                tracing::info!("Listening...");
                let listen_fut = async {
                    loop {
                        // Spawn an echoer task for each connection
                        //
                        // These tasks WILL outlive a change in IPs, but that's fine I suppose,
                        // if their interface closed, the connection would drop anyway.
                        let (stream, peer_addr) = match listener.accept().await {
                            Ok(s) => s,
                            Err(e) => {
                                tracing::warn!(?e, "Listener accept error");
                                continue;
                            }
                        };
                        tracing::info!(?addr, "Accepting secure connection from {peer_addr:?}");
                        if stream.set_nodelay(true).is_err() {
                            tracing::warn!("Failed to set nodelay");
                            continue;
                        };
                        // TODO: time this out to prevent hanging?
                        let stream = match acceptor.accept(stream).await {
                            Ok(s) => s,
                            Err(e) => {
                                tracing::warn!(?e, "Acceptor error");
                                continue;
                            }
                        };
                        let (rd, wr) = split(stream);
                        let wr = Arc::new(Mutex::new(wr));
                        stopper::spawn(client_rx_worker(addr, rd, wr.clone(), devices.clone()));
                    }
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

pub async fn client_rx_worker<R: AsyncRead, T: AsyncWrite + Send + 'static>(
    addr: SocketAddr,
    mut rx: ReadHalf<R>,
    tx: Arc<Mutex<WriteHalf<T>>>,
    devices: Arc<Devices>,
) {
    // cobs buffering
    let mut rx_buf = [0u8; 4096];
    let mut buf = vec![];
    let context = DispatchContext {
        addr,
        tx,
        devices,
        sub_stoppers: Arc::new(Mutex::new(HashMap::new())),
    };

    // For each received RX frame...
    'frame: loop {
        if buf.len() > (1024 * 1024) {
            tracing::warn!(?addr, "Refusing to collect >1MiB, terminating");
            return;
        }
        let Ok(used) = rx.read(&mut rx_buf).await else {
            tracing::warn!(?addr, "Closing");
            return;
        };
        if used == 0 {
            tracing::warn!(?addr, "Closing");
            return;
        }
        let mut window = &rx_buf[..used];
        'msg: while !window.is_empty() {
            if let Some(pos) = window.iter().position(|b| *b == 0) {
                // we found the end of a message, attempt to decode it
                let (now, later) = window.split_at(pos + 1);
                buf.extend_from_slice(now);
                window = later;

                // Can we decode the cobs?
                let res = cobs::decode_vec(&buf);
                buf.clear();
                let Ok(msg) = res else {
                    tracing::warn!(
                        ?addr,
                        discarded = buf.len(),
                        "Discarding bad message (cobs)"
                    );
                    continue 'msg;
                };

                // Can we decode the header?
                let Some((hdr, body)) = VarHeader::take_from_slice(&msg) else {
                    tracing::warn!(?addr, discarded = buf.len(), "Discarding bad message (rpc)");
                    continue 'msg;
                };

                tracing::info!(?addr, "handling msg");
                handle_one(&context, hdr, body.to_vec()).await;
            } else {
                // No rx'd zeroes, just accumulate the whole frame
                buf.extend_from_slice(window);
                continue 'frame;
            }
        }
    }
}

pub struct DispatchContext<T: AsyncWrite + Send + 'static> {
    addr: SocketAddr,
    tx: Arc<Mutex<WriteHalf<T>>>,
    devices: Arc<Devices>,
    sub_stoppers: Arc<Mutex<HashMap<Uuid, Stopper>>>,
}

impl<T> Clone for DispatchContext<T>
where
    T: AsyncWrite + Send + 'static,
{
    fn clone(&self) -> Self {
        Self {
            addr: self.addr,
            tx: self.tx.clone(),
            devices: self.devices.clone(),
            sub_stoppers: self.sub_stoppers.clone(),
        }
    }
}

macro_rules! endpoint_handlers {
    (
           | Endpoint   | handler       |
           | $(-)*      | $(-)*         |
        $( | $ep:ty     | $hdl:ident    | )*
    ) => {
        pub struct Dispatch {

        }

        impl Dispatch {
            #[allow(clippy::new_without_default)]
            pub fn new() -> Self {
                Self { }
            }

            pub fn dispatch<T: AsyncWrite + Send + 'static>(
                &self,
                context: &DispatchContext<T>,
                hdr: VarHeader,
                body: Vec<u8>,
            ) -> Result<(), WireError> {

                let postcard_rpc::header::VarKey::Key8(key) = hdr.key else {
                    return Err(WireError::UnknownKey);
                };

                match key {
                    $(
                        <$ep as Endpoint>::REQ_KEY => {
                            tracing::info!(
                                ?context.addr,
                                endpoint = stringify!($ep),
                                path = <$ep as Endpoint>::PATH,
                                "Matched handler",
                            );
                            let Ok(val) = postcard::from_bytes::<<$ep as Endpoint>::Request>(&body) else {
                                tracing::error!("Bad req?");
                                return Err(WireError::DeserFailed);
                            };
                            let context = context.clone();
                            stopper::spawn(async move {
                                let val: <$ep as Endpoint>::Response = $hdl(&context, hdr.clone(), val).await;
                                let hdr = VarHeader {
                                    key: postcard_rpc::header::VarKey::Key8(<$ep as Endpoint>::RESP_KEY),
                                    seq_no: hdr.seq_no,
                                };
                                let mut resp = hdr.write_to_vec();
                                resp.extend_from_slice(&postcard::to_stdvec(&val).unwrap());
                                let mut resp = cobs::encode_vec(&resp);
                                resp.push(0);
                                let mut guard = context.tx.lock().await;
                                let _ = guard.write_all(&resp).await;
                            });
                            Ok(())
                        }
                    )*
                    _ => Err(WireError::UnknownKey)
                }
            }
        }
    };
}

endpoint_handlers! {
    | Endpoint              | handler               |
    | --------              | -------               |
    | PingEndpoint          | handle_ping           |
    | GetDevicesEndpoint    | handle_get_devices    |
    | GetSchemasEndpoint    | handle_get_schemas    |
    | GetLogsEndpoint       | handle_get_logs       |
    | GetLogsRangeEndpoint  | handle_get_logs_range |
    | GetTopicsEndpoint     | handle_get_topics     |
    | ProxyEndpoint         | handle_proxy          |
    | PublishEndpoint       | handle_publish        |
    | StartStreamEndpoint   | handle_stream_start   |
    | StopStreamEndpoint    | handle_stream_stop    |
}

async fn handle_ping<T: AsyncWrite + Send + 'static>(
    _context: &DispatchContext<T>,
    _hdr: VarHeader,
    body: u32,
) -> u32 {
    body
}

async fn handle_get_devices<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    _hdr: VarHeader,
    _body: (),
) -> Vec<DeviceData> {
    context
        .devices
        .all_devices()
        .into_iter()
        .map(|d| DeviceData {
            serial: d.0.into(),
            name: d.1.name.trim().to_string(),
            is_connected: d.1.connected == ConnectionState::Connected,
            manufacturer: d.1.info.usb_manufacturer,
            product: d.1.info.usb_product,
        })
        .collect()
}

async fn handle_get_schemas<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    _hdr: VarHeader,
    body: u64,
) -> Option<SchemaReport> {
    let device = context.devices.get_device(body.into())?;
    Some(device.schema)
}

async fn handle_get_logs<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    _hdr: VarHeader,
    body: LogRequest,
) -> Option<Vec<Log>> {
    let serial = body.serial.into();

    // check if the device exists
    let _ = context.devices.get_device(serial)?;

    let logs = context
        .devices
        .most_recent_logs(serial, body.count.try_into().ok()?)
        .into_iter()
        .rev()
        .map(|(k, v)| Log {
            uuidv7: k.id.into(),
            msg: v,
        })
        .collect();
    Some(logs)
}

async fn handle_get_logs_range<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    _hdr: VarHeader,
    body: LogRangeRequest,
) -> Option<Vec<Log>> {
    let serial = body.serial.into();

    // check if the device exists
    let _ = context.devices.get_device(serial)?;

    let logs = context
        .devices
        .anchored_logs(serial, body.anchor, body.direction, body.count as usize)
        .into_iter()
        .map(|(k, v)| Log {
            uuidv7: k.id.into(),
            msg: v,
        })
        .collect();
    Some(logs)
}

async fn handle_get_topics<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    _hdr: VarHeader,
    body: TopicRequest,
) -> Option<Vec<TopicMsg>> {
    let serial = body.serial.into();

    // check if the device exists
    let _ = context.devices.get_device(serial)?;

    let logs = context
        .devices
        .most_recent_topics_out_by_path_key(
            serial,
            &body.path,
            body.key,
            body.count.try_into().ok()?,
        )
        .into_iter()
        .rev()
        .map(|(k, v)| TopicMsg {
            uuidv7: k.id.into(),
            msg: v,
        })
        .collect();
    Some(logs)
}

async fn handle_publish<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    _hdr: VarHeader,
    body: PublishRequest,
) -> PublishResponse {
    // TODO: put requests and responses in the db somehow?
    let Some(device) = context.devices.get_device(body.serial.into()) else {
        return PublishResponse::OtherErr("Device not found".into());
    };

    let Some(schema) = device
        .schema
        .topics_in
        .iter()
        .find(|s| (s.path == body.path) && (s.key == body.topic_key))
    else {
        return PublishResponse::OtherErr("Topic not found".into());
    };

    // is the message well formed?
    let Ok(_) = postcard_dyn::from_slice_dyn(&schema.ty, &body.topic_body) else {
        return PublishResponse::OtherErr("Malformed request body".into());
    };

    let Some(conn) = context.devices.get_conn(body.serial).await else {
        return PublishResponse::OtherErr("Connection not found".into());
    };

    let publish_id = Uuid::now_v7();

    context
        .devices
        .record_topic_in(device.serial, publish_id, schema, body.topic_body.clone());

    // make the request
    let seq_no = match body.seq_no.leading_zeros() {
        0..16 => VarSeq::Seq4(body.seq_no),
        16..24 => VarSeq::Seq2(body.seq_no as u16),
        _ => VarSeq::Seq1(body.seq_no as u8),
    };

    let pbl = RpcFrame {
        header: VarHeader {
            key: VarKey::Key8(body.topic_key),
            seq_no,
        },
        body: body.topic_body,
    };
    let res = conn.publish_raw(pbl).await;
    match res {
        Ok(()) => PublishResponse::Sent,
        Err(IoClosed) => PublishResponse::OtherErr("Connection Closed".into()),
    }
}

async fn handle_proxy<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    _hdr: VarHeader,
    body: ProxyRequest,
) -> ProxyResponse {
    // TODO: put requests and responses in the db somehow?
    let Some(device) = context.devices.get_device(body.serial.into()) else {
        return ProxyResponse::OtherErr("Device not found".into());
    };

    let Some(conn) = context.devices.get_conn(body.serial).await else {
        return ProxyResponse::OtherErr("Connection not found".into());
    };

    let Some(schema) = device.schema.endpoints.iter().find(|s| {
        (s.path == body.path) && (s.req_key == body.req_key) && (s.resp_key == body.resp_key)
    }) else {
        return ProxyResponse::OtherErr("Endpoint not found".into());
    };

    // is the message well formed?
    let Ok(_) = postcard_dyn::from_slice_dyn(&schema.req_ty, &body.req_body) else {
        return ProxyResponse::OtherErr("Malformed request body".into());
    };

    let pair_id = Uuid::now_v7();

    context.devices.record_endpoint(
        device.serial,
        pair_id,
        schema.path.clone(),
        schema.req_key,
        body.seq_no,
        body.req_body.clone(),
    );

    let seq_no = match body.seq_no.leading_zeros() {
        0..16 => VarSeq::Seq4(body.seq_no),
        16..24 => VarSeq::Seq2(body.seq_no as u16),
        _ => VarSeq::Seq1(body.seq_no as u8),
    };

    // make the request
    let rqst = RpcFrame {
        header: VarHeader {
            key: VarKey::Key8(body.req_key),
            seq_no,
        },
        body: body.req_body,
    };
    let res = conn.send_resp_raw(rqst, body.resp_key).await;
    match res {
        Ok(x) => {
            if x.header.key != VarKey::Key8(body.resp_key) {
                todo!()
            }
            if x.header.seq_no != seq_no {
                todo!()
            }

            // TODO: validate response?
            context.devices.record_endpoint(
                device.serial,
                pair_id,
                schema.path.clone(),
                body.resp_key,
                body.seq_no,
                x.body.clone(),
            );

            ProxyResponse::Ok {
                resp_key: body.resp_key,
                seq_no: body.seq_no,
                body: x.body,
            }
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
                ProxyResponse::WireErr {
                    resp_key: ERROR_KEY,
                    seq_no: body.seq_no,
                    body: e,
                }
            }
            HostErr::BadResponse => ProxyResponse::OtherErr("Bad Response".into()),
            HostErr::Postcard(error) => {
                ProxyResponse::OtherErr(format!("Postcard error: {error:?}"))
            }
            HostErr::Closed => ProxyResponse::OtherErr("Connection Closed".into()),
        },
    }
}

async fn handle_stream_start<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    _hdr: VarHeader,
    body: TopicStreamRequest,
) -> TopicStreamResult {
    let TopicStreamRequest { serial, path, key } = body;
    // Is this a device we know about?
    let Some(device) = context.devices.get_device(serial.into()) else {
        return TopicStreamResult::NoDeviceKnown;
    };

    let Some(conn) = context.devices.get_conn(serial).await else {
        return TopicStreamResult::DeviceDisconnected;
    };

    let Some(schema) = device
        .schema
        .topics_out
        .iter()
        .find(|s| (s.path == path) && (s.key == key))
        .cloned()
    else {
        return TopicStreamResult::NoSuchTopic;
    };

    let stream_id = Uuid::now_v7();
    let Ok(sub) = conn.subscribe_multi_raw(key, 64).await else {
        return TopicStreamResult::DeviceDisconnected;
    };
    let stopper = Stopper::new();

    {
        let mut guard = context.sub_stoppers.lock().await;
        guard.insert(stream_id, stopper.clone());
    }
    let sub_stopper = context.sub_stoppers.clone();
    let tx = context.tx.clone();
    stopper::spawn(async move {
        subscrobbler(sub, stream_id, tx, schema, stopper).await;
        {
            let mut guard = sub_stopper.lock().await;
            guard.remove(&stream_id);
        }
    });

    TopicStreamResult::Started(stream_id.into())
}

async fn handle_stream_stop<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    _hdr: VarHeader,
    body: Uuidv7,
) {
    let mut guard = context.sub_stoppers.lock().await;
    if let Some(stopper) = guard.remove(&body.into()) {
        stopper.stop();
    }
}

async fn handle_one<T: AsyncWrite + Send + 'static>(
    context: &DispatchContext<T>,
    hdr: VarHeader,
    body: Vec<u8>,
) {
    let dispach = Dispatch::new();
    match dispach.dispatch(context, hdr, body) {
        Ok(()) => {}
        Err(_) => todo!(),
    }
}

async fn subscrobbler<T: AsyncWrite + Send + 'static>(
    mut sub: RawMultiSubscription,
    stream_id: Uuid,
    tx: Arc<Mutex<WriteHalf<T>>>,
    _schema: TopicReport,
    stopper: Stopper,
) {
    let passthru_fut = async move {
        // TODO: Validate the schema of all messages?
        loop {
            let m = sub.recv().await?;
            let hdr = VarHeader {
                key: VarKey::Key8(<SubscribeTopic as Topic>::TOPIC_KEY),
                seq_no: m.header.seq_no,
            };
            let mut resp = hdr.write_to_vec();
            let val = TopicStreamMsg {
                stream_id: stream_id.into(),
                msg: m.body,
            };
            resp.extend_from_slice(&postcard::to_stdvec(&val).unwrap());
            let mut resp = cobs::encode_vec(&resp);
            resp.push(0);
            {
                let mut guard = tx.lock().await;
                let Ok(_) = guard.write_all(&resp).await else {
                    return Result::<(), MultiSubRxError>::Ok(());
                };
            }
            tracing::debug!(
                ?stream_id,
                seq_no = ?m.header.seq_no,
                "Proxied topic message to client",
            );
        }
    };

    select! {
        _ = stopper.wait_stopped() => {
            tracing::info!(?stream_id, "Closing topic proxy stream due to commanded stoppage");
        }
        res = passthru_fut => {
            tracing::info!(?stream_id, ?res, "Closing topic proxy due to subscrobbler stoppage");
        }
    }
}
