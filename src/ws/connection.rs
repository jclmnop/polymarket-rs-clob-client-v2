#![expect(
    clippy::module_name_repetitions,
    reason = "Connection types expose their domain in the name for clarity"
)]

use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use backoff::backoff::Backoff as _;
use futures::{SinkExt as _, StreamExt as _};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until, timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, protocol::frame::coding::CloseCode},
};

use super::config::{Config, HeartbeatType};
use super::error::WsError;
use super::parser::ParserWorker;
use super::traits::MessageParser;
use crate::auth::Credentials;
use crate::ws::WithCredentials;
use crate::{Result, error::Error};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;
const BROADCAST_CAPACITY: usize = 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// Connection state tracking.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    /// Not connected (also the terminal state after shutdown or retry exhaustion).
    Disconnected,
    /// Attempting to connect.
    Connecting,
    /// Successfully connected.
    Connected {
        /// When the connection was established.
        since: std::time::Instant,
    },
    /// Reconnecting after failure.
    Reconnecting {
        /// Consecutive unsuccessful or short-lived connection attempts.
        attempt: u32,
    },
}

impl ConnectionState {
    /// Check if the connection is currently active.
    #[must_use]
    pub const fn is_connected(self) -> bool {
        matches!(self, Self::Connected { .. })
    }
}

/// Details of the most recent peer-initiated WebSocket close.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseInfo {
    /// WebSocket close code, absent when the peer supplied no close payload.
    pub code: Option<u16>,
    /// Server-provided close reason.
    pub reason: String,
    /// Whether this close ends the logical connection instead of triggering a retry.
    pub terminal: bool,
}

/// Only public connection handles own this object; the worker must never own it.
struct TaskOwner {
    stop: watch::Sender<bool>,
    done: watch::Receiver<bool>,
    task: Mutex<Option<JoinHandle<()>>>,
    abort: AbortHandle,
}

impl Drop for TaskOwner {
    fn drop(&mut self) {
        // The worker selects cancellation during connect, backoff, read, and write.
        // Let it send a bounded best-effort Close rather than detaching an immortal socket.
        self.stop.send_replace(true);
    }
}

struct Completion {
    state: watch::Sender<ConnectionState>,
    done: watch::Sender<bool>,
}

impl Drop for Completion {
    fn drop(&mut self) {
        self.state.send_replace(ConnectionState::Disconnected);
        self.done.send_replace(true);
    }
}

enum SessionEnd {
    Shutdown,
    PeerClosed(CloseInfo),
    Failed(WsError),
}

/// Owns a reconnecting WebSocket connection.
///
/// Clones share one connection. Dropping the last owner requests shutdown; `shutdown()`
/// additionally waits for socket/task cleanup. JSON parsing and publication run on a
/// dedicated thread, separate from socket reads and heartbeats. Subscription receivers
/// do not own the connection and finish after terminal shutdown, even if a client handle
/// is retained.
#[derive(Clone)]
pub struct ConnectionManager<M, P>
where
    M: DeserializeOwned + Debug + Clone + Send + 'static,
    P: MessageParser<M>,
{
    owner: Arc<TaskOwner>,
    state_rx: watch::Receiver<ConnectionState>,
    close_rx: watch::Receiver<Option<CloseInfo>>,
    generation: Arc<AtomicU64>,
    sender_tx: mpsc::UnboundedSender<String>,
    broadcast_tx: broadcast::WeakSender<M>,
    _phantom: PhantomData<P>,
}

impl<M, P> ConnectionManager<M, P>
where
    M: DeserializeOwned + Debug + Clone + Send + 'static,
    P: MessageParser<M>,
{
    /// Create a connection manager and start its owned background worker.
    pub fn new(endpoint: String, config: Config, parser: P) -> Result<Self> {
        if config.heartbeat_interval.is_zero() || config.heartbeat_timeout.is_zero() {
            return Err(Error::validation(
                "WebSocket heartbeat durations must be positive",
            ));
        }
        let (sender_tx, sender_rx) = mpsc::unbounded_channel();
        let (broadcast_tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        let weak_broadcast = broadcast_tx.downgrade();
        let (state_tx, state_rx) = watch::channel(ConnectionState::Disconnected);
        let (close_tx, close_rx) = watch::channel(None);
        let (stop, stop_rx) = watch::channel(false);
        let (done_tx, done) = watch::channel(false);
        let generation = Arc::new(AtomicU64::new(0));
        let task_generation = Arc::clone(&generation);
        let completion = Completion {
            state: state_tx,
            done: done_tx,
        };

        #[cfg(feature = "tracing")]
        let span = tracing::info_span!(
            "websocket",
            endpoint = %log_endpoint(&endpoint),
            connection_id = %uuid::Uuid::new_v4()
        );
        #[cfg(feature = "tracing")]
        let mut parser = span.in_scope(|| ParserWorker::spawn(&config, parser, broadcast_tx))?;
        #[cfg(not(feature = "tracing"))]
        let mut parser = ParserWorker::spawn(&config, parser, broadcast_tx)?;
        let worker = async move {
            // Constructed outside the future so even abort-before-first-poll signals completion.
            let completion = completion;
            let mut parser_exited = parser.exit_receiver();
            let drain_timeout = config.parser_drain_timeout;
            tokio::select! {
                () = Self::connection_loop(
                    endpoint,
                    config,
                    sender_rx,
                    &mut parser,
                    &completion.state,
                    close_tx,
                    stop_rx,
                    task_generation,
                ) => {},
                _ = parser_exited.wait_for(|exited| *exited) => {
                    #[cfg(feature = "tracing")]
                    tracing::error!("WebSocket parser worker exited unexpectedly; terminating connection; data may be missing");
                }
            }
            if let Err(error) = parser.shutdown(drain_timeout).await {
                #[cfg(feature = "tracing")]
                tracing::error!(%error, "WebSocket parser shutdown failed");
                #[cfg(not(feature = "tracing"))]
                let _error = error;
            }
            drop(completion);
        };
        #[cfg(feature = "tracing")]
        let worker = tracing::Instrument::instrument(worker, span);
        let task = tokio::spawn(worker);
        let abort = task.abort_handle();
        Ok(Self {
            owner: Arc::new(TaskOwner {
                stop,
                done,
                task: Mutex::new(Some(task)),
                abort,
            }),
            state_rx,
            close_rx,
            generation,
            sender_tx,
            broadcast_tx: weak_broadcast,
            _phantom: PhantomData,
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Worker inputs must not retain their public owner"
    )]
    async fn connection_loop(
        endpoint: String,
        config: Config,
        mut sender_rx: mpsc::UnboundedReceiver<String>,
        parser: &mut ParserWorker,
        state_tx: &watch::Sender<ConnectionState>,
        close_tx: watch::Sender<Option<CloseInfo>>,
        mut stop: watch::Receiver<bool>,
        generation: Arc<AtomicU64>,
    ) {
        let mut attempt = 0_u32;
        let mut backoff: backoff::ExponentialBackoff = config.reconnect.clone().into();
        loop {
            if *stop.borrow() || sender_rx.is_closed() {
                break;
            }
            state_tx.send_replace(ConnectionState::Connecting);
            let connected = tokio::select! {
                biased;
                () = cancelled(&mut stop) => break,
                result = timeout(CONNECT_TIMEOUT, connect_async(&endpoint)) => result,
            };
            let mut alive_for = Duration::ZERO;
            let end = match connected {
                Ok(Ok((mut socket, _))) => {
                    generation.fetch_add(1, Ordering::AcqRel);
                    let since = Instant::now();
                    state_tx.send_replace(ConnectionState::Connected {
                        since: std::time::Instant::now(),
                    });
                    let end = tokio::select! {
                        biased;
                        () = cancelled(&mut stop) => SessionEnd::Shutdown,
                        end = Self::handle_connection(&mut socket, &mut sender_rx, &config, parser) => end,
                    };
                    alive_for = since.elapsed();
                    // A received Close already queued its reply inside tungstenite.
                    match &end {
                        SessionEnd::Shutdown => {
                            // Preserve queued unsubscribe requests when the last channel owner
                            // goes away. Reject new work and bound the entire drain + Close,
                            // including an unresponsive peer or a large outgoing queue.
                            sender_rx.close();
                            drop(
                                timeout(CLOSE_TIMEOUT, async {
                                    while let Ok(text) = sender_rx.try_recv() {
                                        socket.send(Message::Text(text.into())).await?;
                                    }
                                    socket.close(None).await
                                })
                                .await,
                            );
                        }
                        SessionEnd::PeerClosed(_) => {
                            drop(timeout(CLOSE_TIMEOUT, socket.flush()).await);
                        }
                        SessionEnd::Failed(_) => {}
                    }
                    end
                }
                Ok(Err(error)) => SessionEnd::Failed(WsError::Connection(error)),
                Err(_) => SessionEnd::Failed(WsError::Timeout),
            };
            let parser_failed = matches!(
                &end,
                SessionEnd::Failed(WsError::ParserQueueFull { .. } | WsError::ParserWorkerFailed)
            );
            #[cfg(feature = "tracing")]
            if parser_failed && let SessionEnd::Failed(error) = &end {
                tracing::error!(%error, "WebSocket parser handoff failed; terminating connection");
            }
            // Fence accepted frames before publishing terminal close metadata or advancing
            // the transport generation. This also preserves final data followed by Close.
            // Only a resolved-market close has a known final frame. In this case
            // publish the terminal reason before waking single-session receivers.
            let resolved = matches!(&end,SessionEnd::PeerClosed(close) if close.terminal);
            if !resolved {
                state_tx.send_replace(ConnectionState::Disconnected);
            }
            if let Err(error) = parser.drain(config.parser_drain_timeout).await {
                #[cfg(feature = "tracing")]
                tracing::error!(%error, "WebSocket parser drain failed; terminating connection");
                #[cfg(not(feature = "tracing"))]
                let _error = error;
                break;
            }
            if parser_failed {
                break;
            }
            match end {
                SessionEnd::Shutdown => break,
                SessionEnd::PeerClosed(close) => {
                    #[cfg(feature = "tracing")]
                    if close.code == Some(1000) || close.code == Some(1001) {
                        tracing::info!(code = ?close.code, reason = %close.reason, terminal = close.terminal,
                            generation = generation.load(Ordering::Acquire), age_ms = alive_for.as_millis(),
                            "WebSocket peer closed connection");
                    } else {
                        tracing::warn!(code = ?close.code, reason = %close.reason, terminal = close.terminal,
                            generation = generation.load(Ordering::Acquire), age_ms = alive_for.as_millis(),
                            "WebSocket peer closed connection");
                    }
                    let terminal = close.terminal;
                    close_tx.send_replace(Some(close));
                    if terminal {
                        state_tx.send_replace(ConnectionState::Disconnected);
                        break;
                    }
                }
                SessionEnd::Failed(error) => {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(%error, generation = generation.load(Ordering::Acquire),
                        age_ms = alive_for.as_millis(), "WebSocket transport interrupted");
                    #[cfg(not(feature = "tracing"))]
                    let _ = error;
                }
            }
            if *stop.borrow() || sender_rx.is_closed() {
                break;
            }
            // A successful handshake is not evidence of a stable connection.
            if alive_for >= config.reconnect.reset_after {
                attempt = 0;
                backoff.reset();
            }
            attempt = attempt.saturating_add(1);
            if config
                .reconnect
                .max_attempts
                .is_some_and(|max| attempt >= max)
            {
                #[cfg(feature = "tracing")]
                tracing::warn!(attempt, "WebSocket retry limit reached");
                break;
            }
            state_tx.send_replace(ConnectionState::Reconnecting { attempt });
            let Some(delay) = backoff.next_backoff() else {
                break;
            };
            #[cfg(feature = "tracing")]
            tracing::debug!(attempt, ?delay, "Scheduling WebSocket reconnect");
            tokio::select! {
                biased;
                () = cancelled(&mut stop) => break,
                () = sleep(delay) => {}
            }
        }
        // The parser owns the only strong broadcast sender and closes streams on shutdown.
    }

    async fn handle_connection(
        socket: &mut WsStream,
        sender_rx: &mut mpsc::UnboundedReceiver<String>,
        config: &Config,
        parser: &mut ParserWorker,
    ) -> SessionEnd {
        let mut ticks = interval_at(
            Instant::now() + config.heartbeat_interval,
            config.heartbeat_interval,
        );
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut pong_deadline = None;
        // CLOB's first frame must be a subscription, including after reconnect.
        let mut heartbeat_ready = matches!(config.heartbeat_type, HeartbeatType::ControlFrame);
        loop {
            // Enforce deadlines even on busy feeds, without prioritizing the outgoing queue
            // over inbound PONGs (or incoming data over queued subscription requests).
            if pong_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return SessionEnd::Failed(WsError::HeartbeatTimeout);
            }
            let deadline = pong_deadline.unwrap_or_else(Instant::now);
            tokio::select! {
                () = sleep_until(deadline), if pong_deadline.is_some() => {
                    return SessionEnd::Failed(WsError::HeartbeatTimeout);
                }
                text = sender_rx.recv() => {
                    let Some(text) = text else { return SessionEnd::Shutdown; };
                    if let Err(error) = send_frame(socket, Message::Text(text.into()), config.heartbeat_timeout).await {
                        return SessionEnd::Failed(error);
                    }
                    heartbeat_ready = true;
                }
                _ = ticks.tick(), if heartbeat_ready && pong_deadline.is_none() => {
                    pong_deadline = Some(Instant::now() + config.heartbeat_timeout);
                    if let Err(error) = send_frame(socket, config.heartbeat_type.ping(), config.heartbeat_timeout).await {
                        return SessionEnd::Failed(error);
                    }
                }
                next = socket.next() => {
                    match next {
                        Some(Ok(Message::Text(text))) if text == "PONG" && matches!(config.heartbeat_type, HeartbeatType::Text) => {
                            pong_deadline = None;
                        }
                        Some(Ok(Message::Pong(payload))) if payload.as_ref() == HeartbeatType::BYTES
                            && matches!(config.heartbeat_type, HeartbeatType::ControlFrame) => {
                            pong_deadline = None;
                        }
                        Some(Ok(Message::Text(text))) => {
                            // RTDS sends an empty subscription acknowledgement.
                            if text.is_empty() { continue; }
                            if let Err(error) = parser.enqueue(text) {
                                return SessionEnd::Failed(error);
                            }
                        }
                        Some(Ok(Message::Ping(_))) => {
                            match timeout(config.heartbeat_timeout, socket.flush()).await {
                                Ok(Ok(())) => {}
                                Ok(Err(error)) => return SessionEnd::Failed(WsError::Connection(error)),
                                Err(_) => return SessionEnd::Failed(WsError::Timeout),
                            }
                        }
                        Some(Ok(Message::Close(frame))) => {
                            let code = frame.as_ref().map(|f| u16::from(f.code));
                            let reason = frame.map_or_else(String::new, |f| f.reason.to_string());
                            let terminal = config.stop_on_market_resolution
                                && code == Some(u16::from(CloseCode::Normal))
                                && reason.trim().eq_ignore_ascii_case("all subscribed assets resolved");
                            return SessionEnd::PeerClosed(CloseInfo { code, reason, terminal });
                        }
                        Some(Err(error)) => return SessionEnd::Failed(WsError::Connection(error)),
                        None => return SessionEnd::Failed(WsError::ConnectionClosed),
                        _ => {}
                    }
                }
            }
        }
    }

    /// Stop this shared connection without waiting for cleanup.
    ///
    /// This affects every clone. New sends are rejected immediately.
    pub fn request_shutdown(&self) {
        self.owner.stop.send_replace(true);
    }

    /// Stop this shared connection and wait for bounded socket/task cleanup.
    ///
    /// Safe to call concurrently or repeatedly. Does not depend on the peer replying.
    pub async fn shutdown(&self) -> Result<()> {
        self.request_shutdown();
        let mut done = self.owner.done.clone();
        if let Ok(result) = timeout(SHUTDOWN_TIMEOUT, done.wait_for(|done| *done))
            .await
            .map(|result| result.map(|_| ()))
        {
            result.map_err(|_closed| WsError::ConnectionClosed)?;
        } else {
            self.owner.abort.abort();
            timeout(SHUTDOWN_TIMEOUT, done.wait_for(|done| *done))
                .await
                .map_err(|_elapsed| WsError::Timeout)?
                .map_err(|_closed| WsError::ConnectionClosed)?;
        }
        let task = self
            .owner
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.await.map_err(|error| {
                WsError::InvalidMessage(format!("WebSocket worker failed: {error}"))
            })?;
        }
        Ok(())
    }

    /// True after shutdown was requested or the logical connection terminated.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        *self.owner.stop.borrow() || *self.owner.done.borrow() || self.sender_tx.is_closed()
    }

    /// Number of successful transport handshakes for this logical connection.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Details of the most recent peer close, including terminal market resolution.
    #[must_use]
    pub fn close_info(&self) -> Option<CloseInfo> {
        self.close_rx.borrow().clone()
    }

    /// Send a subscription request to the WebSocket server.
    pub fn send<R: Serialize>(&self, request: &R) -> Result<()> {
        if self.is_closed() {
            return Err(WsError::ConnectionClosed.into());
        }
        self.sender_tx
            .send(serde_json::to_string(request)?)
            .map_err(|_closed| WsError::ConnectionClosed)?;
        Ok(())
    }

    /// Send an authenticated subscription request.
    pub fn send_authenticated<R: WithCredentials>(
        &self,
        request: &R,
        credentials: &Credentials,
    ) -> Result<()> {
        if self.is_closed() {
            return Err(WsError::ConnectionClosed.into());
        }
        // as_authenticated already returns serialized JSON, not a value to serialize again.
        self.sender_tx
            .send(request.as_authenticated(credentials)?)
            .map_err(|_closed| WsError::ConnectionClosed)?;
        Ok(())
    }

    /// Get the current connection state.
    #[must_use]
    pub fn state(&self) -> ConnectionState {
        *self.state_rx.borrow()
    }

    /// Subscribe to incoming messages. Terminal connections return a closed receiver.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<M> {
        self.broadcast_tx.upgrade().map_or_else(
            || {
                let (_, receiver) = broadcast::channel(1);
                receiver
            },
            |sender| sender.subscribe(),
        )
    }

    /// Subscribe to connection state changes.
    #[must_use]
    pub fn state_receiver(&self) -> watch::Receiver<ConnectionState> {
        self.state_rx.clone()
    }
}

async fn cancelled(stop: &mut watch::Receiver<bool>) {
    drop(stop.wait_for(|stop| *stop).await);
}

async fn send_frame(
    socket: &mut WsStream,
    frame: Message,
    limit: Duration,
) -> std::result::Result<(), WsError> {
    timeout(limit, socket.send(frame))
        .await
        .map_err(|_elapsed| WsError::Timeout)?
        .map_err(WsError::Connection)
}

#[cfg(feature = "tracing")]
fn log_endpoint(endpoint: &str) -> String {
    let Ok(mut url) = url::Url::parse(endpoint) else {
        return "<invalid endpoint>".to_owned();
    };
    let _: std::result::Result<(), ()> = url.set_username("");
    let _: std::result::Result<(), ()> = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

#[cfg(all(test, feature = "tracing"))]
mod tests {
    #[test]
    fn log_endpoint_redacts_credentials_query_and_fragment() {
        assert_eq!(
            super::log_endpoint("wss://name:secret@example.org/ws?token=private#fragment"),
            "wss://example.org/ws",
            "endpoint span must not expose authentication material"
        );
        assert_eq!(
            super::log_endpoint("invalid endpoint with secret"),
            "<invalid endpoint>",
            "invalid endpoints must not be echoed into logs"
        );
    }
}
