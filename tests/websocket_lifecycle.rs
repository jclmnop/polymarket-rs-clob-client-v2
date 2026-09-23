#![cfg(all(feature = "clob", feature = "ws", feature = "rtds"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Assertions in bounded loopback tests"
)]

use futures::{SinkExt as _, StreamExt as _};
use polymarket_client_sdk_v2::{
    auth::Credentials,
    clob::ws::{ChannelType, Client as ClobClient},
    rtds::{ChainlinkTwapWindow, Client as RtdsClient},
    types::{Address, B256, U256},
    ws::{
        ConnectionManager, MessageParser,
        config::{Config, HeartbeatType},
        connection::ConnectionState,
    },
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::{
    net::TcpListener,
    sync::broadcast,
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    accept_async,
    tungstenite::{
        Message,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

#[derive(Clone, Default)]
enum Behavior {
    #[default]
    Pong,
    NoPong,
    WrongPong,
    Close {
        code: CloseCode,
        reason: &'static str,
        delays: Vec<Duration>,
    },
}

#[derive(Default)]
struct Observed {
    active: AtomicUsize,
    opens: Mutex<Vec<Instant>>,
    requests: Mutex<Vec<(usize, Value)>>,
    text_pings: AtomicUsize,
    control_pings: AtomicUsize,
    early_pings: AtomicUsize,
    client_closes: AtomicUsize,
}

struct SocketGuard(Arc<Observed>);
impl Drop for SocketGuard {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Server {
    endpoint: String,
    seen: Arc<Observed>,
    close: broadcast::Sender<()>,
    task: JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Server {
    async fn start(behavior: Behavior) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("ws://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Observed::default());
        let (close, _) = broadcast::channel(8);
        let (observed, control) = (Arc::clone(&seen), close.clone());
        let task = tokio::spawn(async move {
            let mut sockets = tokio::task::JoinSet::new();
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let observed = Arc::clone(&observed);
                let behavior = behavior.clone();
                let mut close = control.subscribe();
                sockets.spawn(async move {
                    observed.active.fetch_add(1, Ordering::SeqCst);
                    let _guard = SocketGuard(Arc::clone(&observed));
                    let Ok(mut ws) = accept_async(socket).await else { return; };
                    let index = {
                        let mut opens = observed.opens.lock().unwrap();
                        opens.push(Instant::now());
                        opens.len()
                    };
                    let mut subscribed = false;
                    let mut data_tick = tokio::time::interval(Duration::from_millis(20));
                    loop {
                        tokio::select! {
                            _ = close.recv() => {
                                drop(ws.send(Message::Close(Some(CloseFrame { code: CloseCode::Away, reason: "fixture restart".into() }))).await);
                                return;
                            }
                            _ = data_tick.tick(), if matches!(behavior, Behavior::NoPong | Behavior::WrongPong) => {
                                if ws.send(Message::Text(json!({"fixture":true}).to_string().into())).await.is_err() { return; }
                            }
                            msg = ws.next() => match msg {
                                Some(Ok(Message::Text(text))) if text == "PING" => {
                                    observed.text_pings.fetch_add(1, Ordering::SeqCst);
                                    if !subscribed { observed.early_pings.fetch_add(1, Ordering::SeqCst); }
                                    if matches!(behavior, Behavior::Pong) && ws.send(Message::Text("PONG".into())).await.is_err() { return; }
                                }
                                Some(Ok(Message::Ping(payload))) => {
                                    observed.control_pings.fetch_add(1, Ordering::SeqCst);
                                    if matches!(behavior, Behavior::WrongPong) {
                                        // Replace tungstenite's automatically queued matching reply.
                                        if ws.send(Message::Pong(b"wrong".as_slice().into())).await.is_err() { return; }
                                    } else if ws.send(Message::Pong(payload)).await.is_err() { return; }
                                }
                                Some(Ok(Message::Text(text))) => {
                                    subscribed = true;
                                    let request = serde_json::from_str(&text).unwrap();
                                    observed.requests.lock().unwrap().push((index, request));
                                    if let Behavior::Close { code, reason, delays } = &behavior {
                                        sleep(delays.get(index - 1).copied().unwrap_or_default()).await;
                                        drop(ws.send(Message::Close(Some(CloseFrame { code: *code, reason: (*reason).into() }))).await);
                                        return;
                                    }
                                }
                                Some(Ok(Message::Close(_))) => {
                                    observed.client_closes.fetch_add(1, Ordering::SeqCst);
                                    drop(ws.flush().await);
                                    return;
                                }
                                None | Some(Err(_)) => return,
                                _ => {}
                            }
                        }
                    }
                });
            }
        });
        Self {
            endpoint,
            seen,
            close,
            task,
        }
    }
    fn connections(&self) -> usize {
        self.seen.opens.lock().unwrap().len()
    }
    async fn connected(&self) {
        until(|| self.connections() >= 1).await;
    }
    async fn empty(&self) {
        until(|| self.seen.active.load(Ordering::SeqCst) == 0).await;
    }
}

async fn until(mut ready: impl FnMut() -> bool) {
    timeout(Duration::from_secs(5), async {
        while !ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition did not become true within five seconds");
}

fn config() -> Config {
    let mut config = Config::default();
    config.heartbeat_interval = Duration::from_millis(50);
    config.heartbeat_timeout = Duration::from_millis(250);
    config.reconnect.initial_backoff = Duration::from_millis(30);
    config.reconnect.max_backoff = Duration::from_millis(100);
    config
}

#[derive(Clone)]
struct Parser;
impl MessageParser<Value> for Parser {
    fn parse(&self, bytes: &[u8]) -> polymarket_client_sdk_v2::Result<Vec<Value>> {
        Ok(vec![serde_json::from_slice(bytes)?])
    }
}
fn raw(server: &Server, config: Config) -> ConnectionManager<Value, Parser> {
    ConnectionManager::new(server.endpoint.clone(), config, Parser).unwrap()
}

#[tokio::test]
async fn bare_manager_last_drop_closes_socket_and_receivers() {
    let server = Server::start(Behavior::Pong).await;
    let manager = raw(&server, config());
    let mut rx = manager.subscribe();
    manager.send(&json!({"subscribe":true})).unwrap();
    server.connected().await;
    drop(manager);
    server.empty().await;
    timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(server.seen.client_closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn clob_last_clone_drop_closes_socket_even_with_retained_stream() {
    let server = Server::start(Behavior::Pong).await;
    let client = ClobClient::new(&server.endpoint, config()).unwrap();
    let mut stream = Box::pin(client.subscribe_orderbook(vec![U256::from(1)]).unwrap());
    let clone = client.clone();
    drop(client);
    server.connected().await;
    sleep(Duration::from_millis(180)).await;
    assert_eq!(server.seen.active.load(Ordering::SeqCst), 1);
    drop(clone);
    server.empty().await;
    assert!(
        timeout(Duration::from_secs(1), stream.next())
            .await
            .unwrap()
            .is_none()
    );
    sleep(Duration::from_millis(200)).await;
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn rtds_last_drop_closes_without_retaining_reconnect_task() {
    let server = Server::start(Behavior::Pong).await;
    let client = RtdsClient::new(&server.endpoint, config()).unwrap();
    let mut stream = Box::pin(
        client
            .subscribe_chainlink_twap_prices(
                Some("btc/usd".into()),
                ChainlinkTwapWindow::SixtySeconds,
            )
            .unwrap(),
    );
    server.connected().await;
    until(|| server.seen.control_pings.load(Ordering::SeqCst) >= 3).await;
    assert_eq!(server.seen.text_pings.load(Ordering::SeqCst), 0);
    drop(client);
    server.empty().await;
    assert!(
        timeout(Duration::from_secs(1), stream.next())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn explicit_shutdown_is_idempotent_and_shared_clones_cannot_reopen() {
    let server = Server::start(Behavior::Pong).await;
    let client = ClobClient::new(&server.endpoint, config()).unwrap();
    let clone = client.clone();
    let mut stream = Box::pin(client.subscribe_orderbook(vec![U256::from(1)]).unwrap());
    server.connected().await;
    let (a, b) = tokio::join!(client.shutdown(), clone.shutdown());
    a.unwrap();
    b.unwrap();
    server.empty().await;
    assert!(stream.next().await.is_none());
    assert!(clone.subscribe_orderbook(vec![U256::from(2)]).is_err());
    client.shutdown().await.unwrap();
    assert_eq!(server.connections(), 1);
}

#[tokio::test]
async fn last_unsubscribe_retires_channel_and_deliberate_resubscribe_creates_one() {
    let server = Server::start(Behavior::Pong).await;
    let client = ClobClient::new(&server.endpoint, config()).unwrap();
    for _ in 0..10 {
        let stream = client.subscribe_orderbook(vec![U256::from(1)]).unwrap();
        until(|| server.seen.active.load(Ordering::SeqCst) == 1).await;
        client.unsubscribe_orderbook(&[U256::from(1)]).unwrap();
        server.empty().await;
        drop(stream);
    }
    assert_eq!(server.connections(), 10);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn text_heartbeat_waits_for_first_subscription_even_if_delayed() {
    let server = Server::start(Behavior::Pong).await;
    let manager = raw(&server, config());
    server.connected().await;
    sleep(Duration::from_millis(350)).await;
    assert_eq!(server.seen.text_pings.load(Ordering::SeqCst), 0);
    manager.send(&json!({"subscribe":true})).unwrap();
    until(|| server.seen.text_pings.load(Ordering::SeqCst) >= 3).await;
    assert_eq!(server.seen.early_pings.load(Ordering::SeqCst), 0);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn heartbeat_timeout_reconnects_even_while_business_data_continues() {
    let server = Server::start(Behavior::NoPong).await;
    let manager = raw(&server, config());
    let mut data = manager.subscribe();
    manager.send(&json!({"subscribe":true})).unwrap();
    until(|| server.connections() >= 2).await;
    data.try_recv().unwrap();
    manager.shutdown().await.unwrap();
    server.empty().await;
}

#[tokio::test]
async fn mismatched_control_pong_cannot_satisfy_heartbeat() {
    let server = Server::start(Behavior::WrongPong).await;
    let mut config = config();
    config.heartbeat_type = HeartbeatType::ControlFrame;
    let manager = raw(&server, config);
    until(|| server.connections() >= 2).await;
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn clob_reconnect_resubscribes_before_heartbeat() {
    let server = Server::start(Behavior::Pong).await;
    let client = ClobClient::new(&server.endpoint, config()).unwrap();
    let _stream = client.subscribe_orderbook(vec![U256::from(1)]).unwrap();
    until(|| !server.seen.requests.lock().unwrap().is_empty()).await;
    server.close.send(()).unwrap();
    until(|| {
        server
            .seen
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(connection, _)| *connection == 2)
    })
    .await;
    until(|| server.seen.text_pings.load(Ordering::SeqCst) >= 3).await;
    assert_eq!(server.seen.early_pings.load(Ordering::SeqCst), 0);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn resolved_public_market_is_terminal_and_stream_ends_with_client_retained() {
    let server = Server::start(Behavior::Close {
        code: CloseCode::Normal,
        reason: "all subscribed assets resolved",
        delays: vec![],
    })
    .await;
    let client = ClobClient::new(&server.endpoint, config()).unwrap();
    let mut stream = Box::pin(client.subscribe_orderbook(vec![U256::from(1)]).unwrap());
    assert!(
        timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .is_none()
    );
    let info = client.close_info(ChannelType::Market).unwrap();
    assert_eq!(info.code, Some(1000));
    assert_eq!(info.reason, "all subscribed assets resolved");
    assert!(info.terminal);
    sleep(Duration::from_millis(300)).await;
    assert_eq!(server.connections(), 1);
    let mut next = Box::pin(client.subscribe_orderbook(vec![U256::from(2)]).unwrap());
    assert!(
        timeout(Duration::from_secs(2), next.next())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(server.connections(), 2);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn resolution_reason_is_not_terminal_on_rtds_or_authenticated_user_channel() {
    let server = Server::start(Behavior::Close {
        code: CloseCode::Normal,
        reason: "all subscribed assets resolved",
        delays: vec![],
    })
    .await;
    let rtds = RtdsClient::new(&server.endpoint, config()).unwrap();
    let _stream = rtds
        .subscribe_chainlink_twap_prices(Some("btc/usd".into()), ChainlinkTwapWindow::SixtySeconds)
        .unwrap();
    until(|| server.connections() >= 2).await;
    assert!(!rtds.close_info().unwrap().terminal);
    rtds.shutdown().await.unwrap();
    server.empty().await;
    let before = server.connections();
    let client = ClobClient::new(&server.endpoint, config())
        .unwrap()
        .authenticate(
            Credentials::new(uuid::Uuid::new_v4(), "fixture".into(), "fixture".into()),
            Address::ZERO,
        )
        .unwrap();
    let _stream = client.subscribe_user_events(vec![B256::ZERO]).unwrap();
    until(|| server.connections() >= before + 2).await;
    assert!(!client.close_info(ChannelType::User).unwrap().terminal);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn successful_handshake_short_close_loops_back_off_and_exhaust_attempts() {
    let server = Server::start(Behavior::Close {
        code: CloseCode::Policy,
        reason: "fixture policy",
        delays: vec![],
    })
    .await;
    let mut config = config();
    config.reconnect.initial_backoff = Duration::from_millis(100);
    config.reconnect.max_backoff = Duration::from_secs(1);
    config.reconnect.backoff_multiplier = 4.0;
    config.reconnect.max_attempts = Some(3);
    let client = ClobClient::new(&server.endpoint, config).unwrap();
    let mut stream = Box::pin(client.subscribe_orderbook(vec![U256::from(1)]).unwrap());
    assert!(
        timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .is_none()
    );
    let opens = server.seen.opens.lock().unwrap().clone();
    assert_eq!(opens.len(), 3);
    assert!(opens[2].duration_since(opens[1]) >= Duration::from_millis(180));
    let info = client.close_info(ChannelType::Market).unwrap();
    assert_eq!(info.code, Some(1008));
    assert_eq!(info.reason, "fixture policy");
    assert!(!info.terminal);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn stable_connection_resets_retry_budget() {
    let server = Server::start(Behavior::Close {
        code: CloseCode::Away,
        reason: "fixture restart",
        delays: vec![Duration::ZERO, Duration::from_millis(250), Duration::ZERO],
    })
    .await;
    let mut config = config();
    config.reconnect.max_attempts = Some(2);
    config.reconnect.reset_after = Duration::from_millis(150);
    config.heartbeat_timeout = Duration::from_secs(1);
    let client = ClobClient::new(&server.endpoint, config).unwrap();
    let _stream = client.subscribe_orderbook(vec![U256::from(1)]).unwrap();
    until(|| server.connections() >= 3).await;
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_interrupts_pending_websocket_handshake() {
    use tokio::io::AsyncReadExt as _;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}", listener.local_addr().unwrap());
    let manager = ConnectionManager::new(endpoint, config(), Parser).unwrap();
    let (mut socket, _) = listener.accept().await.unwrap();
    // Server never replies to the HTTP upgrade; shutdown must cancel connect_async.
    timeout(Duration::from_secs(2), manager.shutdown())
        .await
        .unwrap()
        .unwrap();
    let mut bytes = Vec::new();
    timeout(Duration::from_secs(2), socket.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert!(manager.is_closed());
    assert_eq!(manager.state(), ConnectionState::Disconnected);
}

#[tokio::test]
async fn shutdown_interrupts_retry_backoff() {
    let server = Server::start(Behavior::Close {
        code: CloseCode::Away,
        reason: "restart",
        delays: vec![],
    })
    .await;
    let mut config = config();
    config.reconnect.initial_backoff = Duration::from_secs(10);
    config.reconnect.max_backoff = Duration::from_secs(10);
    let manager = raw(&server, config);
    manager.send(&json!({"subscribe":true})).unwrap();
    until(|| matches!(manager.state(), ConnectionState::Reconnecting { .. })).await;
    timeout(Duration::from_secs(2), manager.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(server.connections(), 1);
    assert!(manager.is_closed());
}

#[tokio::test]
async fn zero_heartbeat_durations_are_validation_errors_not_task_panics() {
    let server = Server::start(Behavior::Pong).await;
    let mut config = config();
    config.heartbeat_interval = Duration::ZERO;
    assert!(ConnectionManager::new(server.endpoint.clone(), config, Parser).is_err());
}

#[tokio::test]
async fn shutdown_interrupts_a_blocked_writer_and_bounds_queued_unsubscribe_drain() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}", listener.local_addr().unwrap());
    let (ready, established) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _unread_socket = accept_async(socket).await.unwrap();
        ready.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    let mut config = config();
    config.heartbeat_timeout = Duration::from_secs(30);
    let manager = ConnectionManager::new(endpoint, config, Parser).unwrap();
    let mut receiver = manager.subscribe();
    timeout(Duration::from_secs(2), established)
        .await
        .unwrap()
        .unwrap();
    let request = json!({"fixture": "x".repeat(1024 * 1024)});
    for _ in 0..12 {
        manager.send(&request).unwrap();
    }
    sleep(Duration::from_millis(50)).await;
    timeout(Duration::from_secs(3), manager.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(
        manager.is_closed(),
        "shutdown must finish despite an unread full socket"
    );
    assert!(
        receiver.recv().await.is_err(),
        "worker shutdown closes subscribers"
    );
    server.abort();
}
