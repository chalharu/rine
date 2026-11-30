//! gRPC server wiring.
//!
//! Transport *mechanism* lives here: applying a [`TlsIdentity`] to rustls,
//! serving plaintext and TLS listeners on one shared backend, and routing
//! each accepted connection: HTTP/2 preface (or TLS ALPN `h2`) goes to the
//! gRPC router, anything else (GET /health, /version, /metrics) to the
//! plain-HTTP handler. Transport *configuration* (flag parsing, file reads,
//! URL interpretation) lives with the binary (`rine/src/listen.rs`); this
//! module only consumes an address plus already-loaded identity bytes.

use std::{net::SocketAddr, pin::Pin, sync::Arc, time::Duration};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};

use crate::{
    backend::Backend,
    cluster::{ClusterService, MaintenanceService},
    etcdserverpb::{
        cluster_server::ClusterServer, kv_server::KvServer, lease_server::LeaseServer,
        maintenance_server::MaintenanceServer, watch_server::WatchServer,
    },
    http::{HttpState, Metrics},
    kv::KvService,
    lease::{LeaseManager, LeaseService},
    watch::WatchService,
};

pub struct EtcdServer {
    backend: Arc<dyn Backend>,
}

/// Loaded TLS identity for one `https://` listener: PEM-encoded server
/// certificate chain, private key, and the optional client CA root (mTLS).
/// Bytes only — no file paths: loading them is the binary's job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsIdentity {
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
    pub client_ca: Option<Vec<u8>>,
}

/// One client listener: address plus optional TLS identity. `https://`
/// listeners require an identity; `http://` listeners stay plaintext.
pub struct ListenAddr {
    pub addr: SocketAddr,
    pub tls: Option<TlsIdentity>,
}

impl EtcdServer {
    pub fn new(backend: Arc<dyn Backend>) -> Self {
        Self { backend }
    }

    /// Serve several listeners (mixed `http://` plaintext and `https://` TLS)
    /// on one shared backend and one shared lease manager.
    pub async fn serve_many(self, listeners: Vec<ListenAddr>) -> anyhow::Result<()> {
        if listeners.is_empty() {
            anyhow::bail!("no listen addresses");
        }
        let listeners = normalize_listeners(listeners);
        if listeners.is_empty() {
            anyhow::bail!("no listen addresses");
        }
        // rustls 0.23 leaves process-wide provider selection to the
        // application; without this every TLS handshake panics.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let writes: crate::backend::CommitLock = Arc::new(tokio::sync::Mutex::new(()));
        // One metrics registry for every listener: per-listener state would
        // multiply the process collector and gauge sets by listener count.
        let metrics = Arc::new(Metrics::new());
        let http = HttpState::with_metrics(self.backend.clone(), metrics.clone());
        let leases = LeaseManager::new(self.backend.clone(), writes.clone(), metrics);
        leases.spawn_expiry_loop();
        // An IPv6 wildcard (`[::]:port`) is dual-stack by default and
        // already covers IPv4: binding `0.0.0.0:port` next to it fails with
        // EADDRINUSE. `normalize_listeners` merges such pairs when their TLS
        // settings match; whatever IPv4/IPv6 overlap remains (different TLS,
        // or a specific IPv4 next to a wildcard IPv6) needs `IPV6_V6ONLY` so
        // both sockets can coexist.
        let v6_isolated: Vec<bool> = listeners
            .iter()
            .map(|l| {
                l.addr.ip().is_unspecified()
                    && l.addr.is_ipv6()
                    && listeners
                        .iter()
                        .any(|o| o.addr.is_ipv4() && o.addr.port() == l.addr.port())
            })
            .collect();
        let mut set = tokio::task::JoinSet::new();
        for (l, ipv6_only) in listeners.into_iter().zip(v6_isolated) {
            let (backend, leases, writes, http) = (
                self.backend.clone(),
                leases.clone(),
                writes.clone(),
                http.clone(),
            );
            let addr = l.addr;
            set.spawn(async move {
                Self::serve_on(l.addr, l.tls, ipv6_only, backend, leases, writes, http)
                    .await
                    .map_err(|e| anyhow::anyhow!("listener {addr}: {e:#}"))
            });
        }
        while let Some(res) = set.join_next().await {
            res??;
        }
        Ok(())
    }

    async fn serve_on(
        addr: SocketAddr,
        tls: Option<TlsIdentity>,
        ipv6_only: bool,
        backend: Arc<dyn Backend>,
        leases: LeaseManager,
        writes: crate::backend::CommitLock,
        http: HttpState,
    ) -> anyhow::Result<()> {
        let metrics = http.metrics();
        let scheme = if tls.is_some() { "https" } else { "http" };
        let client_url = format!("{scheme}://{addr}");
        tracing::info!(%addr, tls = tls.is_some(), "serving etcd-compatible gRPC");
        let (health_reporter, health_service) = tonic_health::server::health_reporter();
        health_reporter.set_serving::<KvServer<KvService>>().await;
        health_reporter
            .set_serving::<WatchServer<WatchService>>()
            .await;
        health_reporter
            .set_serving::<LeaseServer<LeaseService>>()
            .await;
        health_reporter
            .set_serving::<ClusterServer<ClusterService>>()
            .await;
        health_reporter
            .set_serving::<MaintenanceServer<MaintenanceService>>()
            .await;
        let router = tonic::transport::Server::builder()
            .add_service(KvServer::new(KvService::new(
                backend.clone(),
                writes,
                metrics.clone(),
            )))
            .add_service(WatchServer::new(WatchService::new(
                backend.clone(),
                metrics.clone(),
            )))
            .add_service(LeaseServer::new(LeaseService::new(
                backend.clone(),
                leases,
                metrics.clone(),
            )))
            .add_service(ClusterServer::new(ClusterService::new(
                backend.clone(),
                client_url,
                metrics.clone(),
            )))
            .add_service(MaintenanceServer::new(MaintenanceService::new(
                backend.clone(),
                metrics,
            )))
            .add_service(health_service);
        let (grpc_tx, grpc_rx) =
            tokio::sync::mpsc::unbounded_channel::<Result<Conn, std::io::Error>>();
        let listener = bind_listener(addr, ipv6_only)?;
        tokio::spawn(accept_loop(listener, tls, grpc_tx, http));
        router
            .serve_with_incoming(tokio_stream::wrappers::UnboundedReceiverStream::new(
                grpc_rx,
            ))
            .await?;
        Ok(())
    }
}

/// Deduplicate exact duplicates and merge `0.0.0.0:port` + `[::]:port`
/// pairs with identical TLS settings into a single dual-stack `[::]:port`
/// listener. On Linux a dual-stack `[::]` socket already covers IPv4, so
/// binding both wildcards on one port always fails with EADDRINUSE; one
/// socket serves both families instead.
fn normalize_listeners(listeners: Vec<ListenAddr>) -> Vec<ListenAddr> {
    // Exact duplicates (same address, same TLS identity) bind the same
    // socket twice: keep the first.
    let mut deduped: Vec<ListenAddr> = Vec::with_capacity(listeners.len());
    for l in listeners {
        if !deduped.iter().any(|e| e.addr == l.addr && e.tls == l.tls) {
            deduped.push(l);
        }
    }
    // Merge wildcard pairs with matching TLS into one dual-stack socket.
    let mut merged: Vec<ListenAddr> = Vec::with_capacity(deduped.len());
    for l in deduped {
        let is_v4_wildcard = l.addr.is_ipv4() && l.addr.ip().is_unspecified();
        let is_v6_wildcard = l.addr.is_ipv6() && l.addr.ip().is_unspecified();
        if is_v4_wildcard
            && merged.iter().any(|e| {
                e.addr.is_ipv6()
                    && e.addr.ip().is_unspecified()
                    && e.addr.port() == l.addr.port()
                    && e.tls == l.tls
            })
        {
            // The `[::]:port` entry is already queued: it covers this
            // `0.0.0.0:port` via IPv4-mapped addresses, so drop the latter.
            tracing::info!(
                port = l.addr.port(),
                "merging 0.0.0.0 and [::] listeners into dual-stack [::]"
            );
            continue;
        }
        if is_v6_wildcard
            && let Some(v4) = merged.iter().position(|e| {
                e.addr.is_ipv4()
                    && e.addr.ip().is_unspecified()
                    && e.addr.port() == l.addr.port()
                    && e.tls == l.tls
            })
        {
            // The `0.0.0.0:port` entry came first: replace it with this
            // `[::]:port` dual-stack socket.
            tracing::info!(
                port = l.addr.port(),
                "merging 0.0.0.0 and [::] listeners into dual-stack [::]"
            );
            merged.remove(v4);
        }
        merged.push(l);
    }
    merged
}

/// Bind with explicit `IPV6_V6ONLY` control. `TcpListener::bind` leaves the
/// flag at the OS default (dual-stack on Linux), which makes a wildcard
/// `[::]:port` collide with any IPv4 socket on the same port. Callers pass
/// `ipv6_only = true` for wildcard IPv6 sockets that must coexist with an
/// IPv4 listener on the same port, `false` otherwise (single `[::]`
/// keeps serving IPv4 via mapped addresses).
fn bind_listener(addr: SocketAddr, ipv6_only: bool) -> std::io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};

    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    if addr.is_ipv6() {
        socket.set_only_v6(ipv6_only)?;
    }
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    socket.set_nonblocking(true)?;
    TcpListener::from_std(std::net::TcpListener::from(socket))
}

/// Serve `backend` on an OS-assigned plaintext port and wait until a real
/// Range succeeds. Returns the `http://` endpoint for gRPC clients.
/// Test and embedding helper so the bind/serve/readiness probe lives
/// once instead of once per integration test.
pub async fn serve_ephemeral(backend: Arc<dyn Backend>) -> String {
    use crate::etcdserverpb::{RangeRequest, kv_client::KvClient};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let endpoint = format!("http://{addr}");
    tokio::spawn(async move {
        EtcdServer::new(backend)
            .serve_many(vec![ListenAddr { addr, tls: None }])
            .await
            .unwrap();
    });
    // Wait until servable.
    for _ in 0..50 {
        if let Ok(mut c) = KvClient::connect(endpoint.clone()).await
            && c.range(RangeRequest {
                key: b"x".to_vec(),
                ..Default::default()
            })
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    endpoint
}

/// One accepted connection, plaintext or already TLS-terminated, feeding
/// either the gRPC router or the plain-HTTP handler.
enum Conn {
    Plain(TcpStream),
    // Boxed: the TLS stream is ~1KB and every pooled connection would
    // otherwise pay that size (`large_enum_variant`).
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_flush(cx),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

impl tonic::transport::server::Connected for Conn {
    type ConnectInfo = tonic::transport::server::TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        let (local_addr, remote_addr) = match self {
            Conn::Plain(s) => (s.local_addr().ok(), s.peer_addr().ok()),
            Conn::Tls(s) => {
                let inner = &s.get_ref().0;
                (inner.local_addr().ok(), inner.peer_addr().ok())
            }
        };
        tonic::transport::server::TcpConnectInfo {
            local_addr,
            remote_addr,
        }
    }
}

/// True when the socket opens with the HTTP/2 connection preface, i.e. a
/// gRPC client. Anything else (GET /health, Prometheus scrape) is HTTP/1.1.
/// Peeking never consumes, so the socket passes on untouched.
async fn is_grpc(sock: &TcpStream) -> bool {
    let mut head = [0u8; 4];
    let mut n = 0;
    let peek = async {
        while n < head.len() {
            let m = sock.peek(&mut head[n..]).await?;
            if m == 0 {
                break;
            }
            n += m;
        }
        Ok::<_, std::io::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(5), peek)
        .await
        .is_ok()
        && head == *b"PRI "
}

fn tls_acceptor(id: &TlsIdentity) -> anyhow::Result<tokio_rustls::TlsAcceptor> {
    use rustls::{
        RootCertStore,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _},
        server::WebPkiClientVerifier,
    };
    let certs = CertificateDer::pem_slice_iter(&id.cert).collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_slice(&id.key)?;
    let builder = rustls::ServerConfig::builder();
    let builder = match &id.client_ca {
        Some(pem) => {
            let cas = CertificateDer::pem_slice_iter(pem).collect::<Result<Vec<_>, _>>()?;
            let mut roots = RootCertStore::empty();
            roots.add_parsable_certificates(cas);
            builder
                .with_client_cert_verifier(WebPkiClientVerifier::builder(Arc::new(roots)).build()?)
        }
        None => builder.with_no_client_auth(),
    };
    let mut config = builder.with_single_cert(certs, key)?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

/// Accept forever on one listener, routing gRPC to the tonic router and
/// plain HTTP to [`HttpState`](crate::http::HttpState). Runs as a task;
/// accept errors are logged and skipped, never fatal.
async fn accept_loop(
    listener: TcpListener,
    tls: Option<TlsIdentity>,
    grpc_tx: tokio::sync::mpsc::UnboundedSender<Result<Conn, std::io::Error>>,
    http: HttpState,
) {
    let acceptor = tls.as_ref().map(tls_acceptor);
    let acceptor = match acceptor {
        Some(Ok(a)) => Some(a),
        Some(Err(e)) => {
            tracing::error!("invalid TLS identity: {e:#}");
            return;
        }
        None => None,
    };
    loop {
        let (sock, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                tracing::warn!("accept failed: {e}");
                continue;
            }
        };
        // Small gRPC responses must not wait for Nagle: without this, a
        // response split across packets stalls ~40ms on the client's
        // delayed ACK. tonic/hyper cannot set it — the socket is ours.
        if let Err(e) = sock.set_nodelay(true) {
            tracing::warn!("set_nodelay failed: {e}");
        }
        let (grpc_tx, http) = (grpc_tx.clone(), http.clone());
        let acceptor = acceptor.clone();
        tokio::spawn(async move {
            if let Some(acceptor) = acceptor {
                match acceptor.accept(sock).await {
                    Ok(tls) => {
                        let h2 = tls.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
                        if h2 {
                            let _ = grpc_tx.send(Ok(Conn::Tls(Box::new(tls))));
                        } else {
                            http.serve_conn(Conn::Tls(Box::new(tls))).await;
                        }
                    }
                    Err(e) => tracing::warn!("TLS handshake failed: {e}"),
                }
                return;
            }
            if is_grpc(&sock).await {
                let _ = grpc_tx.send(Ok(Conn::Plain(sock)));
            } else {
                http.serve_conn(Conn::Plain(sock)).await;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryBackend;

    #[tokio::test]
    async fn empty_listeners_are_rejected() {
        let err = EtcdServer::new(Arc::new(MemoryBackend::new()))
            .serve_many(Vec::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no listen addresses"));
    }

    fn plain(addr: &str) -> ListenAddr {
        ListenAddr {
            addr: addr.parse().unwrap(),
            tls: None,
        }
    }

    fn tls_identity(tag: &[u8]) -> TlsIdentity {
        TlsIdentity {
            cert: tag.to_vec(),
            key: tag.to_vec(),
            client_ca: None,
        }
    }

    #[test]
    fn wildcard_pair_merges_regardless_of_order() {
        for pair in [
            vec![plain("0.0.0.0:2379"), plain("[::]:2379")],
            vec![plain("[::]:2379"), plain("0.0.0.0:2379")],
        ] {
            let merged = normalize_listeners(pair);
            assert_eq!(merged.len(), 1);
            assert_eq!(merged[0].addr, "[::]:2379".parse().unwrap());
        }
    }

    #[test]
    fn wildcard_pair_with_different_tls_stays_split() {
        let pair = vec![
            plain("0.0.0.0:2379"),
            ListenAddr {
                addr: "[::]:2379".parse().unwrap(),
                tls: Some(tls_identity(b"id")),
            },
        ];
        assert_eq!(normalize_listeners(pair).len(), 2);
    }

    #[test]
    fn exact_duplicates_deduped_but_tls_split_kept() {
        // Same address and same TLS: one socket is enough.
        let dupes = vec![plain("127.0.0.1:2379"), plain("127.0.0.1:2379")];
        assert_eq!(normalize_listeners(dupes).len(), 1);
        // Same address with different TLS cannot share a socket.
        let split = vec![
            plain("127.0.0.1:2379"),
            ListenAddr {
                addr: "127.0.0.1:2379".parse().unwrap(),
                tls: Some(tls_identity(b"id")),
            },
        ];
        assert_eq!(normalize_listeners(split).len(), 2);
    }

    #[tokio::test]
    async fn wildcard_sockets_coexist_with_v6_only() {
        // Hold an IPv4 wildcard socket on an OS-assigned port, then check
        // the IPv6 wildcard on the same port: dual-stack collides
        // (the reported EADDRINUSE), v6-only coexists.
        let v4 = bind_listener("0.0.0.0:0".parse().unwrap(), false).unwrap();
        let port = v4.local_addr().unwrap().port();
        let v6: SocketAddr = format!("[::]:{port}").parse().unwrap();
        match bind_listener(v6, false) {
            Ok(_) => panic!("dual-stack [::] should collide with 0.0.0.0 on {port}"),
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {}
            Err(e) => panic!("expected EADDRINUSE, got {e:?}"),
        }
        let _isolated = bind_listener(v6, true).unwrap();
    }

    #[tokio::test]
    async fn dual_stack_wildcards_serve_both_families() {
        use crate::etcdserverpb::{RangeRequest, kv_client::KvClient};

        // Reproduces the reported failure: requesting both wildcards on one
        // port must not fail with EADDRINUSE.
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        let listeners = normalize_listeners(vec![
            plain(&format!("0.0.0.0:{port}")),
            plain(&format!("[::]:{port}")),
        ]);
        assert_eq!(listeners.len(), 1);
        let bound_port = listeners[0].addr.port();

        let server = tokio::spawn(async move {
            EtcdServer::new(Arc::new(MemoryBackend::new()))
                .serve_many(listeners)
                .await
                .unwrap();
        });
        let v4_endpoint = format!("http://127.0.0.1:{bound_port}");
        for _ in 0..50 {
            if let Ok(mut c) = KvClient::connect(v4_endpoint.clone()).await
                && c.range(RangeRequest {
                    key: b"x".to_vec(),
                    ..Default::default()
                })
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        // IPv4 path works.
        let mut kv = KvClient::connect(v4_endpoint).await.unwrap();
        kv.range(RangeRequest {
            key: b"x".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
        // IPv6 path works on hosts with loopback v6.
        if let Ok(mut kv6) = KvClient::connect(format!("http://[::1]:{bound_port}")).await {
            kv6.range(RangeRequest {
                key: b"x".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        server.abort();
    }
}
