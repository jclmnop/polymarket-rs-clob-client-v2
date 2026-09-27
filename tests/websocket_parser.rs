#![cfg(feature = "ws")]
#![allow(clippy::unwrap_used, reason = "Assertions in bounded loopback tests")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use futures::{SinkExt as _, StreamExt as _};
use polymarket_client_sdk_v2::ws::{ConnectionManager, MessageParser, config::Config};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{
    accept_async,
    tungstenite::{
        Message,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

const LIMIT: Duration = Duration::from_secs(3);

struct Parser {
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<mpsc::Receiver<()>>,
}

impl MessageParser<Value> for Parser {
    fn parse(&self, bytes: &[u8]) -> polymarket_client_sdk_v2::Result<Vec<Value>> {
        if let Some(entered) = self.entered.lock().unwrap().take() {
            entered.send(()).unwrap();
            // A timeout keeps regressions from leaving immortal blocked test threads.
            self.release.lock().unwrap().recv_timeout(LIMIT).unwrap();
        }
        Ok(vec![serde_json::from_slice(bytes)?])
    }
}

fn parser() -> (Parser, oneshot::Receiver<()>, mpsc::Sender<()>) {
    let (entered, started) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    (
        Parser {
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(wait),
        },
        started,
        release,
    )
}

fn config() -> Config {
    let mut config = Config::default();
    config.heartbeat_interval = Duration::from_millis(20);
    config.heartbeat_timeout = Duration::from_millis(100);
    config.reconnect.initial_backoff = Duration::from_millis(10);
    config.reconnect.max_backoff = Duration::from_millis(20);
    config
}

#[tokio::test]
async fn blocking_parser_does_not_block_runtime_socket_reads_or_heartbeats() {
    // Intentionally a single-threaded runtime: inline blocking parsing would stall both
    // socket tasks and cannot pass this test merely by moving to another Tokio worker.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}", listener.local_addr().unwrap());
    let pings = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&pings);
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(socket).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::Text("".into())).await.unwrap(); // RTDS-style empty ACK
        ws.send(Message::Text("1".into())).await.unwrap();
        ws.send(Message::Text("2".into())).await.unwrap();
        while let Some(message) = ws.next().await {
            match message.unwrap() {
                Message::Text(text) if text == "PING" => {
                    observed.fetch_add(1, Ordering::SeqCst);
                    ws.send(Message::Text("PONG".into())).await.unwrap();
                }
                Message::Close(_) => {
                    drop(ws.flush().await);
                    break;
                }
                _ => {}
            }
        }
    });
    let (parser, entered, release) = parser();
    let manager = ConnectionManager::new(endpoint, config(), parser).unwrap();
    let mut messages = manager.subscribe();
    manager.send(&json!({"subscribe": true})).unwrap();
    timeout(LIMIT, entered).await.unwrap().unwrap();
    timeout(LIMIT, async {
        while pings.load(Ordering::SeqCst) < 10 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        manager.generation(),
        1,
        "parsing caused a heartbeat reconnect"
    );
    release.send(()).unwrap();
    for expected in [1, 2] {
        assert_eq!(
            timeout(LIMIT, messages.recv()).await.unwrap().unwrap(),
            expected,
            "frames/PONGs were parsed out of order"
        );
    }
    manager.shutdown().await.unwrap();
    timeout(LIMIT, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn reconnect_waits_for_old_generation_to_finish_publication() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(socket).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::Text("1".into())).await.unwrap();
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::Away,
            reason: "restart".into(),
        })))
        .await
        .unwrap();
        drop(ws);
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(socket).await.unwrap();
        ws.send(Message::Text("2".into())).await.unwrap();
        while let Some(message) = ws.next().await {
            if matches!(message.unwrap(), Message::Close(_)) {
                drop(ws.flush().await);
                break;
            }
        }
    });
    let (parser, entered, release) = parser();
    let manager = ConnectionManager::new(endpoint, config(), parser).unwrap();
    let mut messages = manager.subscribe();
    manager.send(&json!({"subscribe": true})).unwrap();
    timeout(LIMIT, entered).await.unwrap().unwrap();
    sleep(Duration::from_millis(150)).await;
    assert!(
        !manager.state().is_connected(),
        "closed transport was reported healthy while draining"
    );
    assert_eq!(
        manager.generation(),
        1,
        "generation advanced before queued data was parsed"
    );
    release.send(()).unwrap();
    for expected in [1, 2] {
        assert_eq!(
            timeout(LIMIT, messages.recv()).await.unwrap().unwrap(),
            expected,
            "reconnect reordered data"
        );
    }
    assert_eq!(manager.generation(), 2, "second transport never connected");
    manager.shutdown().await.unwrap();
    timeout(LIMIT, server).await.unwrap().unwrap();
}

#[tokio::test]
async fn final_message_is_delivered_before_terminal_close() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(socket).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::Text("1".into())).await.unwrap();
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "all subscribed assets resolved".into(),
        })))
        .await
        .unwrap();
    });
    let (parser, entered, release) = parser();
    let mut config = config();
    config.stop_on_market_resolution = true;
    let manager = ConnectionManager::new(endpoint, config, parser).unwrap();
    let mut messages = manager.subscribe();
    manager.send(&json!({"subscribe": true})).unwrap();
    timeout(LIMIT, entered).await.unwrap().unwrap();
    timeout(LIMIT, server).await.unwrap().unwrap();
    release.send(()).unwrap();
    assert_eq!(
        timeout(LIMIT, messages.recv()).await.unwrap().unwrap(),
        1,
        "final message was discarded"
    );
    assert!(
        timeout(LIMIT, messages.recv()).await.unwrap().is_err(),
        "terminal close must end stream"
    );
    assert!(
        manager.close_info().unwrap().terminal,
        "close metadata was lost"
    );
    manager.shutdown().await.unwrap();
}

struct ImmediateParser {
    panic: bool,
}
impl MessageParser<Value> for ImmediateParser {
    fn parse(&self, bytes: &[u8]) -> polymarket_client_sdk_v2::Result<Vec<Value>> {
        assert!(!self.panic, "fixture parser panic");
        Ok(vec![serde_json::from_slice(bytes)?])
    }
}

#[tokio::test]
async fn overflow_and_worker_panic_terminate_instead_of_silently_reconnecting() {
    for panic in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(socket).await.unwrap();
            ws.next().await.unwrap().unwrap();
            ws.send(Message::Text("22".into())).await.unwrap();
            // Keep the peer alive and silent; worker failure must be monitored without
            // relying on a subsequent incoming text frame to discover it.
            while let Some(Ok(message)) = ws.next().await {
                if matches!(message, Message::Close(_)) {
                    drop(ws.flush().await);
                    break;
                }
            }
            assert!(
                timeout(Duration::from_millis(150), listener.accept())
                    .await
                    .is_err(),
                "parser failure silently reconnected"
            );
        });
        let mut config = config();
        config.parser_queue_max_bytes = if panic { 1024 } else { 1 };
        let manager = ConnectionManager::new(endpoint, config, ImmediateParser { panic }).unwrap();
        let mut messages = manager.subscribe();
        manager.send(&json!({"subscribe": true})).unwrap();
        assert!(
            timeout(LIMIT, messages.recv()).await.unwrap().is_err(),
            "failed handoff left a live stream"
        );
        manager.shutdown().await.unwrap();
        assert!(manager.is_closed(), "logical connection must terminate");
        timeout(LIMIT, server).await.unwrap().unwrap();
    }
}
