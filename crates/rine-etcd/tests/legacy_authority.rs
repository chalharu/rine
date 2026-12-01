//! Wire-level regression tests for the hyperium/h2#612 compatibility
//! patch (see the `[patch.crates-io]` section in the workspace `Cargo.toml`).
//!
//! Legacy gRPC clients (notably etcdctl 3.3.x, the Ubuntu 22.04 LTS client)
//! send a *bare* IPv6 literal — no brackets, no port — as the `:authority`
//! pseudo-header when dialing an IPv6 endpoint. Unpatched hyper/h2 resets
//! such streams with `PROTOCOL_ERROR`; the patched stack must answer
//! instead, exactly like the real etcd does.
//!
//! These tests speak raw HTTP/2 frames with hand-rolled HPACK so those
//! exact bytes can be reproduced on the wire.

use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::mpsc,
};

use rine_etcd::{
    MemoryBackend,
    server::{EtcdServer, ListenAddr},
};

// --- HTTP/2 framing -----------------------------------------------------------

const PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

const FT_DATA: u8 = 0x0;
const FT_HEADERS: u8 = 0x1;
const FT_RST: u8 = 0x3;
const FT_SETTINGS: u8 = 0x4;
#[allow(dead_code)]
const FT_PING: u8 = 0x6;
const FT_GOAWAY: u8 = 0x7;
const FT_WINDOW_UPDATE: u8 = 0x8;
const FT_CONTINUATION: u8 = 0x9;

const F_END_STREAM: u8 = 0x1;
const F_ACK: u8 = 0x1;
const F_END_HEADERS: u8 = 0x4;

const S_INITIAL_WINDOW_SIZE: u16 = 0x4;
const S_MAX_FRAME_SIZE: u16 = 0x5;

/// Minimal HPACK encoder: literal header fields without indexing and with
/// new names only (RFC 7541 §6.2.2). Deterministic and always valid, which
/// is exactly what a regression test wants.
fn enc_int(dst: &mut Vec<u8>, prefix_bits: u8, flags: u8, mut v: usize) {
    let max = (1usize << prefix_bits) - 1;
    if v < max {
        dst.push(flags | v as u8);
    } else {
        dst.push(flags | max as u8);
        v -= max;
        while v >= 128 {
            dst.push((v as u8 & 0x7f) | 0x80);
            v >>= 7;
        }
        dst.push(v as u8);
    }
}

fn enc_str(dst: &mut Vec<u8>, s: &[u8]) {
    enc_int(dst, 7, 0x00, s.len());
    dst.extend_from_slice(s);
}

fn enc_headers(headers: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, value) in headers {
        // Literal without indexing, new name: index 0, then both the name
        // and the value as plain (non-Huffman) strings.
        out.push(0x00);
        enc_str(&mut out, name);
        enc_str(&mut out, value);
    }
    out
}

fn varint(mut v: usize, dst: &mut Vec<u8>) {
    while v >= 0x80 {
        dst.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

/// Protobuf field with wire type 2 (length-delimited).
fn field_bytes(dst: &mut Vec<u8>, field: u32, data: &[u8]) {
    varint(((field << 3) | 2) as usize, dst);
    varint(data.len(), dst);
    dst.extend_from_slice(data);
}

/// One gRPC message frame (5-byte prefix + protobuf body).
fn grpc_frame(body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(0x00);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

async fn write_frame(
    wr: &mut OwnedWriteHalf,
    kind: u8,
    flags: u8,
    stream: u32,
    payload: &[u8],
) -> anyhow::Result<()> {
    let mut head = [0u8; 9];
    let len = payload.len() as u32;
    head[0..3].copy_from_slice(&len.to_be_bytes()[1..]);
    head[3] = kind;
    head[4] = flags;
    head[5..9].copy_from_slice(&stream.to_be_bytes());
    wr.write_all(&head).await?;
    wr.write_all(payload).await?;
    Ok(())
}

struct Frame {
    kind: u8,
    flags: u8,
    stream: u32,
    payload: Vec<u8>,
}

async fn read_frame(rd: &mut OwnedReadHalf) -> anyhow::Result<Frame> {
    let mut head = [0u8; 9];
    rd.read_exact(&mut head).await?;
    let len = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
    let mut payload = vec![0u8; len];
    if len > 0 {
        rd.read_exact(&mut payload).await?;
    }
    Ok(Frame {
        kind: head[3],
        flags: head[4],
        stream: u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff,
        payload,
    })
}

// --- test client ---------------------------------------------------------------

#[derive(Debug)]
enum Ev {
    Headers {
        id: u32,
        flags: u8,
        payload: Vec<u8>,
    },
    Data {
        id: u32,
        flags: u8,
        payload: Vec<u8>,
    },
    Rst {
        id: u32,
        code: u32,
    },
    GoAway {
        code: u32,
    },
    Continuation {
        id: u32,
        flags: u8,
        payload: Vec<u8>,
    },
    WindowUpdate {
        id: u32,
        inc: u32,
    },
    Settings {
        ack: bool,
        payload: Vec<u8>,
    },
    Other,
}

/// Background frame pump: forwards every inbound frame as an event.
async fn pump(mut rd: OwnedReadHalf, tx: mpsc::UnboundedSender<Ev>) {
    loop {
        let f = match read_frame(&mut rd).await {
            Ok(f) => f,
            Err(_) => break,
        };
        let ev = match f.kind {
            FT_HEADERS => Ev::Headers {
                id: f.stream,
                flags: f.flags,
                payload: f.payload,
            },
            FT_DATA => Ev::Data {
                id: f.stream,
                flags: f.flags,
                payload: f.payload,
            },
            FT_RST if f.payload.len() == 4 => Ev::Rst {
                id: f.stream,
                code: u32::from_be_bytes([f.payload[0], f.payload[1], f.payload[2], f.payload[3]]),
            },
            FT_WINDOW_UPDATE if f.payload.len() == 4 => Ev::WindowUpdate {
                id: f.stream,
                inc: u32::from_be_bytes([f.payload[0], f.payload[1], f.payload[2], f.payload[3]])
                    & 0x7fff_ffff,
            },
            FT_SETTINGS => Ev::Settings {
                ack: f.flags & F_ACK != 0,
                payload: f.payload,
            },
            FT_GOAWAY if f.payload.len() >= 8 => Ev::GoAway {
                code: u32::from_be_bytes([f.payload[4], f.payload[5], f.payload[6], f.payload[7]]),
            },
            FT_CONTINUATION => Ev::Continuation {
                id: f.stream,
                flags: f.flags,
                payload: f.payload,
            },
            _ => Ev::Other,
        };
        if tx.send(ev).is_err() {
            break;
        }
    }
}

fn parse_settings(payload: &[u8]) -> HashMap<u16, u32> {
    let mut out = HashMap::new();
    for kv in payload.as_chunks::<6>().0 {
        out.insert(
            u16::from_be_bytes([kv[0], kv[1]]),
            u32::from_be_bytes([kv[2], kv[3], kv[4], kv[5]]),
        );
    }
    out
}

/// Raw HTTP/2 client with enough flow-control bookkeeping for multi-frame
/// request bodies.
struct RawConn {
    wr: OwnedWriteHalf,
    ev_rx: mpsc::UnboundedReceiver<Ev>,
    conn_send_window: i64,
    peer_init_window: i64,
    stream_send_windows: HashMap<u32, i64>,
    max_frame: u32,
    /// HPACK decoder state is connection-scoped (RFC 7541 §2.3): it must
    /// survive across streams, otherwise indexed references from later
    /// responses fail to resolve.
    decoder: hpack_patched::Decoder<'static>,
}

impl RawConn {
    async fn connect(addr: SocketAddr) -> anyhow::Result<Self> {
        let s = TcpStream::connect(addr).await?;
        let (rd, wr) = s.into_split();
        let (tx, rx) = mpsc::unbounded_channel();
        let mut c = Self {
            wr,
            ev_rx: rx,
            conn_send_window: 65535,
            peer_init_window: 65535,
            stream_send_windows: HashMap::new(),
            max_frame: 16384,
            decoder: hpack_patched::Decoder::new(),
        };
        // Preface + SETTINGS advertising a 1 MiB stream window, like grpc-go.
        let mut st = Vec::new();
        st.extend_from_slice(&S_INITIAL_WINDOW_SIZE.to_be_bytes());
        st.extend_from_slice(&1048576u32.to_be_bytes());
        let mut preface = PREFACE.to_vec();
        preface.extend_from_slice(&{
            let mut h = [0u8; 9];
            let len = st.len() as u32;
            h[0..3].copy_from_slice(&len.to_be_bytes()[1..]);
            h[3] = FT_SETTINGS;
            h
        });
        preface.extend_from_slice(&st);
        c.wr.write_all(&preface).await?;
        tokio::spawn(pump(rd, tx));
        // Wait for the server SETTINGS, ACK it.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let ev = tokio::time::timeout_at(deadline, c.ev_rx.recv())
                .await?
                .ok_or_else(|| anyhow::anyhow!("eof before server SETTINGS"))?;
            match ev {
                Ev::Settings {
                    ack: false,
                    payload,
                } => {
                    for (id, v) in parse_settings(&payload) {
                        if id == S_INITIAL_WINDOW_SIZE {
                            c.peer_init_window = v as i64;
                            for w in c.stream_send_windows.values_mut() {
                                *w += v as i64 - 65535;
                            }
                        }
                        if id == S_MAX_FRAME_SIZE {
                            c.max_frame = v.min(16384);
                        }
                    }
                    write_frame(&mut c.wr, FT_SETTINGS, F_ACK, 0, &[]).await?;
                    break;
                }
                Ev::Settings { ack: true, .. } => break,
                _ => {}
            }
        }
        Ok(c)
    }

    async fn open_stream(
        &mut self,
        id: u32,
        headers: &[(&[u8], &[u8])],
        end: bool,
    ) -> anyhow::Result<()> {
        let mut flags = F_END_HEADERS;
        if end {
            flags |= F_END_STREAM;
        }
        self.stream_send_windows.insert(id, self.peer_init_window);
        let payload = enc_headers(headers);
        write_frame(&mut self.wr, FT_HEADERS, flags, id, &payload).await
    }

    /// Send DATA honoring connection- and stream-level flow control.
    async fn send_data(&mut self, id: u32, mut data: &[u8], end: bool) -> anyhow::Result<()> {
        if data.is_empty() && end {
            write_frame(&mut self.wr, FT_DATA, F_END_STREAM, id, &[]).await?;
            return Ok(());
        }
        while !data.is_empty() {
            // Replenish windows from inbound events. A reset for this stream
            // (e.g. PROTOCOL_ERROR from an unpatched server) must abort the
            // send instead of stalling until the timeout: surface it now so
            // the caller sees the RST code via collect_stream or this error.
            while self.conn_send_window <= 0
                || *self.stream_send_windows.get(&id).unwrap_or(&0) <= 0
            {
                match tokio::time::timeout(Duration::from_secs(10), self.ev_rx.recv()).await? {
                    Some(Ev::WindowUpdate { id: w, inc }) => {
                        if w == 0 {
                            self.conn_send_window += inc as i64;
                        } else if let Some(x) = self.stream_send_windows.get_mut(&w) {
                            *x += inc as i64;
                        }
                    }
                    Some(Ev::Rst { id: w, code }) if w == id => {
                        anyhow::bail!("stream {id} reset during send (code {code:#x})");
                    }
                    Some(Ev::GoAway { code }) => {
                        anyhow::bail!("connection GOAWAY during send (code {code:#x})");
                    }
                    Some(_) => {}
                    None => anyhow::bail!("connection closed while stalled on flow control"),
                }
            }
            let n = (data.len() as i64)
                .min(self.conn_send_window)
                .min(*self.stream_send_windows.get(&id).unwrap_or(&0))
                .min(self.max_frame as i64) as usize;
            let last = end && n == data.len();
            let flags = if last { F_END_STREAM } else { 0 };
            write_frame(&mut self.wr, FT_DATA, flags, id, &data[..n]).await?;
            self.conn_send_window -= n as i64;
            *self.stream_send_windows.get_mut(&id).unwrap() -= n as i64;
            data = &data[n..];
            if last {
                break;
            }
        }
        Ok(())
    }

    async fn window_update(&mut self, id: u32, inc: u32) -> anyhow::Result<()> {
        write_frame(&mut self.wr, FT_WINDOW_UPDATE, 0, id, &inc.to_be_bytes()).await
    }

    /// Decode one complete HPACK block with the connection-scoped decoder.
    fn decode_block(&mut self, buf: &[u8]) -> anyhow::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.decoder
            .decode(buf)
            .map_err(|e| anyhow::anyhow!("hpack decode: {e:?}"))
    }

    /// Assemble a header block that may span HEADERS + CONTINUATION frames.
    /// Returns the decoded headers and whether END_STREAM was set.
    async fn read_header_block(
        &mut self,
        id: u32,
        first_flags: u8,
        first_payload: Vec<u8>,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<(Vec<(Vec<u8>, Vec<u8>)>, bool)> {
        let mut buf = first_payload;
        // END_STREAM may appear on the opening fragment; it repeats on the
        // final CONTINUATION, so preserve it across fragments.
        let mut end_stream = first_flags & F_END_STREAM != 0;
        if first_flags & F_END_HEADERS == 0 {
            loop {
                let ev = tokio::time::timeout_at(deadline, self.ev_rx.recv())
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("eof in header continuation"))?;
                match ev {
                    Ev::Continuation {
                        id: i,
                        flags,
                        payload,
                    } if i == id => {
                        buf.extend_from_slice(&payload);
                        end_stream |= flags & F_END_STREAM != 0;
                        if flags & F_END_HEADERS != 0 {
                            break;
                        }
                    }
                    Ev::Rst { id: i, code } if i == id => {
                        anyhow::bail!("stream {id} reset during headers (code {code:#x})");
                    }
                    Ev::GoAway { code } => {
                        anyhow::bail!("connection GOAWAY during headers (code {code:#x})");
                    }
                    _ => {}
                }
            }
        }
        let headers = self.decode_block(&buf)?;
        Ok((headers, end_stream))
    }

    /// Record received DATA and keep the receive windows topped up.
    async fn on_data(&mut self, id: u32, payload: &[u8]) -> anyhow::Result<()> {
        let n = payload.len() as u32;
        if n > 0 {
            self.window_update(0, n).await?;
            self.window_update(id, n).await?;
        }
        Ok(())
    }

    /// Collect a full unary/stream lifetime: response HEADERS, DATA bytes,
    /// trailers and an optional RST code. Tolerates a trailers-only response
    /// (a single HEADERS frame carrying both `:status` and `grpc-status`).
    async fn collect_stream(
        &mut self,
        id: u32,
    ) -> anyhow::Result<(
        Vec<(Vec<u8>, Vec<u8>)>,
        Vec<u8>,
        Vec<(Vec<u8>, Vec<u8>)>,
        Option<u32>,
    )> {
        let mut resp_headers = Vec::new();
        let mut data = Vec::new();
        let mut trailers = Vec::new();
        let mut got_resp_headers = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let ev = tokio::time::timeout_at(deadline, self.ev_rx.recv())
                .await?
                .ok_or_else(|| anyhow::anyhow!("eof waiting for stream {id}"))?;
            match ev {
                Ev::Headers {
                    id: i,
                    flags,
                    payload,
                } if i == id => {
                    let (h, end_stream) =
                        self.read_header_block(id, flags, payload, deadline).await?;
                    if !got_resp_headers {
                        resp_headers = h;
                        got_resp_headers = true;
                    } else {
                        trailers = h;
                    }
                    if end_stream {
                        break;
                    }
                }
                Ev::Data {
                    id: i,
                    flags,
                    payload,
                } if i == id => {
                    self.on_data(id, &payload).await?;
                    data.extend_from_slice(&payload);
                    if flags & F_END_STREAM != 0 {
                        break;
                    }
                }
                Ev::Rst { id: i, code } if i == id => {
                    return Ok((resp_headers, data, trailers, Some(code)));
                }
                _ => {}
            }
        }
        if trailers.is_empty() {
            trailers = resp_headers.clone();
        }
        Ok((resp_headers, data, trailers, None))
    }
}

fn header<'a>(headers: &'a [(Vec<u8>, Vec<u8>)], name: &[u8]) -> Option<&'a [u8]> {
    headers
        .iter()
        .find(|(n, _)| n.as_slice() == name)
        .map(|(_, v)| v.as_slice())
}

/// Split concatenated gRPC message frames into payloads.
fn grpc_messages(mut data: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while data.len() >= 5 {
        let len = u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
        if data.len() < 5 + len {
            break;
        }
        assert_eq!(data[0], 0x00, "only identity grpc-encoding is used here");
        out.push(data[5..5 + len].to_vec());
        data = &data[5 + len..];
    }
    out
}

async fn start_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let h = tokio::spawn(async move {
        EtcdServer::new(Arc::new(MemoryBackend::new()))
            .serve_many(vec![ListenAddr { addr, tls: None }])
            .await
            .unwrap();
    });
    // Readiness: the server answers the H2 preface once up.
    for _ in 0..100 {
        if let Ok(mut c) = RawConn::connect(addr).await {
            let _ = c.wr.shutdown().await;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (addr, h)
}

fn status_headers(authority: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    vec![
        (b":method".to_vec(), b"POST".to_vec()),
        (b":scheme".to_vec(), b"http".to_vec()),
        (
            b":path".to_vec(),
            b"/etcdserverpb.Maintenance/Status".to_vec(),
        ),
        (b":authority".to_vec(), authority.to_vec()),
        (b"content-type".to_vec(), b"application/grpc".to_vec()),
        (b"te".to_vec(), b"trailers".to_vec()),
    ]
}

async fn status_call(
    authority: &[u8],
) -> anyhow::Result<(Vec<u8>, Vec<(Vec<u8>, Vec<u8>)>, Option<u32>)> {
    let (addr, _h) = start_server().await;
    let mut c = RawConn::connect(addr).await?;
    let owned = status_headers(authority);
    let headers: Vec<(&[u8], &[u8])> = owned
        .iter()
        .map(|(n, v)| (n.as_slice(), v.as_slice()))
        .collect();
    c.open_stream(1, &headers, false).await?;
    c.send_data(1, &grpc_frame(&[]), true).await?;
    let (resp_headers, data, trailers, rst) = c.collect_stream(1).await?;
    assert_eq!(
        header(&resp_headers, b":status"),
        Some(b"200".as_slice()),
        "response headers: {resp_headers:?}"
    );
    Ok((data, trailers, rst))
}

#[tokio::test]
async fn bare_ipv6_authority_is_accepted() {
    // etcdctl 3.3.x sends the bare IPv6 literal (no brackets, no port) as
    // :authority when dialing an IPv6 endpoint. The server must answer
    // instead of resetting the stream with PROTOCOL_ERROR.
    let (data, trailers, rst) = status_call(b"::1").await.unwrap();
    assert_eq!(rst, None);
    let msgs = grpc_messages(&data);
    assert_eq!(msgs.len(), 1);
    assert!(
        msgs[0].windows(b"3.5.0".len()).any(|w| w == b"3.5.0"),
        "StatusResponse should carry the version"
    );
    assert_eq!(header(&trailers, b"grpc-status"), Some(b"0".as_slice()));
}

#[tokio::test]
async fn bracketed_authority_is_accepted() {
    let (data, trailers, rst) = status_call(b"[::1]:1").await.unwrap();
    assert_eq!(rst, None);
    assert_eq!(grpc_messages(&data).len(), 1);
    assert_eq!(header(&trailers, b"grpc-status"), Some(b"0".as_slice()));
}

#[tokio::test]
async fn garbage_authority_is_accepted_like_go() {
    // Go's HTTP/2 server only byte-validates :authority, so the real etcd
    // serves even garbage values. Parity means accepting, not resetting.
    let (data, trailers, rst) = status_call(b"not a valid authority!!").await.unwrap();
    assert_eq!(rst, None);
    assert_eq!(grpc_messages(&data).len(), 1);
    assert_eq!(header(&trailers, b"grpc-status"), Some(b"0".as_slice()));
}

#[tokio::test]
async fn missing_method_is_still_rejected() {
    // Strictness elsewhere is unchanged: a request without :method is
    // malformed and must reset the stream.
    let (addr, _h) = start_server().await;
    let mut c = RawConn::connect(addr).await.unwrap();
    let headers: Vec<(&[u8], &[u8])> = vec![
        (&b":scheme"[..], &b"http"[..]),
        (&b":path"[..], &b"/etcdserverpb.Maintenance/Status"[..]),
        (&b":authority"[..], &b"127.0.0.1"[..]),
        (&b"content-type"[..], &b"application/grpc"[..]),
    ];
    c.open_stream(1, &headers, true).await.unwrap();
    let (_, _, _, rst) = c.collect_stream(1).await.unwrap();
    assert_eq!(rst, Some(0x1));
}

#[tokio::test]
async fn unknown_path_returns_unimplemented_trailers() {
    // Same behavior as observed against hyper/tonic for unknown gRPC paths:
    // HTTP/2 200 with a trailers-only grpc-status 12.
    let (addr, _h) = start_server().await;
    let mut c = RawConn::connect(addr).await.unwrap();
    let headers: Vec<(&[u8], &[u8])> = vec![
        (&b":method"[..], &b"POST"[..]),
        (&b":scheme"[..], &b"http"[..]),
        (&b":path"[..], &b"/nope/Nope"[..]),
        (&b":authority"[..], &b"127.0.0.1"[..]),
        (&b"content-type"[..], &b"application/grpc"[..]),
    ];
    c.open_stream(1, &headers, false).await.unwrap();
    c.send_data(1, &grpc_frame(&[]), true).await.unwrap();
    let (_, _, trailers, rst) = c.collect_stream(1).await.unwrap();
    assert_eq!(rst, None);
    assert_eq!(header(&trailers, b"grpc-status"), Some(b"12".as_slice()));
}

fn proto_field(dst: &mut Vec<u8>, field: u32, data: &[u8]) {
    field_bytes(dst, field, data);
}

#[tokio::test]
async fn large_put_roundtrip_over_raw_h2() {
    // A 300 KiB value forces multi-frame DATA in both directions, exercising
    // flow-control top-ups through the patched path.
    let (addr, _h) = start_server().await;
    let mut c = RawConn::connect(addr).await.unwrap();
    let key = b"raw-big";
    let value: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();

    let put_headers: Vec<(&[u8], &[u8])> = vec![
        (&b":method"[..], &b"POST"[..]),
        (&b":scheme"[..], &b"http"[..]),
        (&b":path"[..], &b"/etcdserverpb.KV/Put"[..]),
        (&b":authority"[..], &b"::1"[..]),
        (&b"content-type"[..], &b"application/grpc"[..]),
        (&b"te"[..], &b"trailers"[..]),
    ];
    c.open_stream(1, &put_headers, false).await.unwrap();
    let mut body = Vec::new();
    proto_field(&mut body, 1, key);
    proto_field(&mut body, 2, &value);
    c.send_data(1, &grpc_frame(&body), true).await.unwrap();
    let (_, _, trailers, rst) = c.collect_stream(1).await.unwrap();
    assert_eq!(rst, None);
    assert_eq!(header(&trailers, b"grpc-status"), Some(b"0".as_slice()));

    let range_headers: Vec<(&[u8], &[u8])> = vec![
        (&b":method"[..], &b"POST"[..]),
        (&b":scheme"[..], &b"http"[..]),
        (&b":path"[..], &b"/etcdserverpb.KV/Range"[..]),
        (&b":authority"[..], &b"::1"[..]),
        (&b"content-type"[..], &b"application/grpc"[..]),
        (&b"te"[..], &b"trailers"[..]),
    ];
    c.open_stream(3, &range_headers, false).await.unwrap();
    let mut rbody = Vec::new();
    proto_field(&mut rbody, 1, key);
    c.send_data(3, &grpc_frame(&rbody), true).await.unwrap();
    let (_, data, trailers, rst) = c.collect_stream(3).await.unwrap();
    assert_eq!(rst, None);
    assert_eq!(header(&trailers, b"grpc-status"), Some(b"0".as_slice()));
    let msgs = grpc_messages(&data);
    assert!(!msgs.is_empty());
    let found = msgs
        .iter()
        .any(|m| m.windows(value.len()).any(|w| w == value.as_slice()));
    assert!(found, "range response should contain the stored value");
}

#[test]
fn hpack_literal_roundtrip() {
    // The hand-rolled HPACK encoder used above must decode cleanly.
    let headers: Vec<(&[u8], &[u8])> = vec![
        (&b":method"[..], &b"POST"[..]),
        (&b":path"[..], &b"/etcdserverpb.Maintenance/Status"[..]),
        (&b"content-type"[..], &b"application/grpc"[..]),
    ];
    let enc = enc_headers(&headers);
    let mut dec = hpack_patched::Decoder::new();
    let got = dec.decode(&enc).unwrap();
    let want: Vec<(Vec<u8>, Vec<u8>)> = headers
        .iter()
        .map(|(n, v)| (n.to_vec(), v.to_vec()))
        .collect();
    assert_eq!(got, want);
}
