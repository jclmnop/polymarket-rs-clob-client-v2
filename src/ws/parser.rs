//! A single long-lived parser thread per logical connection, with a bounded SPSC handoff.
//! Only the socket task enqueues work. A reserved control slot lets it fence all accepted
//! frames before reconnecting, even when the data queue is full. No busy waiting, payload
//! clones, or per-frame tasks/listener allocations are needed.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use event_listener::{Event, Listener as _, listener};
use rtrb::{Consumer, Producer, RingBuffer};
use serde::de::DeserializeOwned;
use tokio::sync::{broadcast, oneshot, watch};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Utf8Bytes;

use super::{MessageParser, WsError, config::Config};
use crate::error::{Error, Kind};

enum Work {
    Text { text: Utf8Bytes, received: Instant },
    Fence(oneshot::Sender<()>),
}

struct Shared {
    ready: Event,
    stop: AtomicBool,
    bytes: AtomicUsize,
}

// The guard signals after the consumer, parser and broadcast sender have been dropped,
// including during unwinding. The connection task monitors this even on an idle socket.
struct Exit(watch::Sender<bool>);

impl Drop for Exit {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

struct Charge<'worker> {
    shared: &'worker Shared,
    bytes: usize,
}

impl Drop for Charge<'_> {
    fn drop(&mut self) {
        self.shared.bytes.fetch_sub(self.bytes, Ordering::Release);
    }
}

pub(super) struct ParserWorker {
    producer: Producer<Work>,
    shared: Arc<Shared>,
    exited: watch::Receiver<bool>,
    thread: Option<JoinHandle<()>>,
    max_frames: usize,
    max_bytes: usize,
}

impl ParserWorker {
    pub(super) fn spawn<M, P>(
        config: &Config,
        parser: P,
        sender: broadcast::Sender<M>,
    ) -> crate::Result<Self>
    where
        M: DeserializeOwned + Clone + Send + 'static,
        P: MessageParser<M>,
    {
        let capacity = config
            .parser_queue_capacity
            .checked_add(1)
            .ok_or_else(|| Error::validation("WebSocket parser queue capacity is too large"))?;
        if config.parser_queue_capacity == 0
            || config.parser_queue_max_bytes == 0
            || config.parser_drain_timeout.is_zero()
        {
            return Err(Error::validation(
                "WebSocket parser limits must be positive",
            ));
        }
        let (producer, consumer) = RingBuffer::new(capacity);
        let shared = Arc::new(Shared {
            ready: Event::new(),
            stop: AtomicBool::new(false),
            bytes: AtomicUsize::new(0),
        });
        let worker_shared = Arc::clone(&shared);
        let (done, exited) = watch::channel(false);
        #[cfg(feature = "tracing")]
        let span = tracing::Span::current();
        #[cfg(feature = "tracing")]
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let thread = thread::Builder::new()
            .name("polymarket-ws-parser".into())
            .spawn(move || {
                let _exit = Exit(done);
                let run = || consume(consumer, worker_shared, parser, sender);
                #[cfg(feature = "tracing")]
                tracing::dispatcher::with_default(&dispatch, || span.in_scope(run));
                #[cfg(not(feature = "tracing"))]
                run();
            })
            .map_err(|error| Error::with_source(Kind::Internal, error))?;
        Ok(Self {
            producer,
            shared,
            exited,
            thread: Some(thread),
            max_frames: config.parser_queue_capacity,
            max_bytes: config.parser_queue_max_bytes,
        })
    }

    pub(super) fn exit_receiver(&self) -> watch::Receiver<bool> {
        self.exited.clone()
    }

    /// Never wait for the consumer. Reserve one slot exclusively for a drain fence.
    pub(super) fn enqueue(&mut self, text: Utf8Bytes) -> Result<(), WsError> {
        if self.producer.is_abandoned() {
            return Err(WsError::ParserWorkerFailed);
        }
        let size = text.len();
        if self.producer.slots() <= 1 {
            return Err(self.full(size));
        }
        self.shared
            .bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |bytes| {
                bytes.checked_add(size).filter(|sum| *sum <= self.max_bytes)
            })
            .map_err(|_current_bytes| self.full(size))?;
        if self
            .producer
            .push(Work::Text {
                text,
                received: Instant::now(),
            })
            .is_err()
        {
            self.shared.bytes.fetch_sub(size, Ordering::Release);
            return Err(self.full(size));
        }
        self.shared.ready.notify(1);
        Ok(())
    }

    fn full(&self, frame_bytes: usize) -> WsError {
        WsError::ParserQueueFull {
            queued_frames: self.max_frames + 1 - self.producer.slots(),
            queued_bytes: self.shared.bytes.load(Ordering::Acquire),
            frame_bytes,
            max_frames: self.max_frames,
            max_bytes: self.max_bytes,
        }
    }

    /// The FIFO fence acknowledges publication, not just removal from the ring.
    /// No generation can advance while its predecessor still has parsing in flight.
    pub(super) async fn drain(&mut self, limit: std::time::Duration) -> Result<(), WsError> {
        let (done, finished) = oneshot::channel();
        self.producer
            .push(Work::Fence(done))
            .map_err(|_full| WsError::ParserWorkerFailed)?;
        self.shared.ready.notify(1);
        tokio::select! {
            result = timeout(limit, finished) => result
                .map_err(|_elapsed| WsError::ParserDrainTimeout)?
                .map_err(|_closed| WsError::ParserWorkerFailed),
            _ = self.exited.wait_for(|exited| *exited) => Err(WsError::ParserWorkerFailed),
        }
    }

    pub(super) async fn shutdown(&mut self, limit: std::time::Duration) -> Result<(), WsError> {
        self.stop();
        timeout(limit, self.exited.wait_for(|exited| *exited))
            .await
            .map_err(|_elapsed| WsError::ParserDrainTimeout)?
            .map_err(|_closed| WsError::ParserWorkerFailed)?;
        if let Some(thread) = self.thread.take() {
            // The worker has finished its cleanup. Reap it off-runtime, never join a
            // potentially CPU-bound parser directly on a Tokio worker.
            tokio::task::spawn_blocking(move || thread.join())
                .await
                .map_err(|_join_error| WsError::ParserWorkerFailed)?
                .map_err(|_panic| WsError::ParserWorkerFailed)?;
        }
        Ok(())
    }

    fn stop(&self) {
        self.shared.stop.store(true, Ordering::Release);
        self.shared.ready.notify(1);
    }
}

impl Drop for ParserWorker {
    fn drop(&mut self) {
        // Also runs if the owning async task is aborted, including before its first poll.
        // Rust cannot interrupt arbitrary user parser code; it exits once parse returns.
        self.stop();
        #[cfg(feature = "tracing")]
        if self.shared.bytes.load(Ordering::Acquire) > 0 {
            tracing::warn!(
                pending_bytes = self.shared.bytes.load(Ordering::Acquire),
                "WebSocket parser stopped with unpublished data"
            );
        }
    }
}

fn consume<M, P>(
    mut consumer: Consumer<Work>,
    shared: Arc<Shared>,
    parser: P,
    sender: broadcast::Sender<M>,
) where
    M: DeserializeOwned + Clone,
    P: MessageParser<M>,
{
    #[cfg(feature = "tracing")]
    let mut last_warning: Option<Instant> = None;
    loop {
        if shared.stop.load(Ordering::Acquire) {
            break;
        }
        let work = if let Ok(work) = consumer.pop() {
            work
        } else {
            listener!(shared.ready => wake);
            // Register before rechecking both predicates: notifications before wait
            // must not strand data or leave a shutdown worker asleep forever.
            if shared.stop.load(Ordering::Acquire) {
                break;
            }
            if let Ok(work) = consumer.pop() {
                work
            } else {
                wake.wait();
                continue;
            }
        };
        match work {
            Work::Fence(done) => {
                let _closed: Result<(), ()> = done.send(());
            }
            Work::Text { text, received } => {
                let _charge = Charge {
                    shared: &shared,
                    bytes: text.len(),
                };
                #[cfg(not(feature = "tracing"))]
                let _received = received;
                #[cfg(feature = "tracing")]
                if received.elapsed() >= std::time::Duration::from_millis(500)
                    && last_warning
                        .is_none_or(|at| at.elapsed() >= std::time::Duration::from_secs(5))
                {
                    tracing::warn!(
                        queue_age_ms = received.elapsed().as_millis(),
                        pending_bytes = shared.bytes.load(Ordering::Acquire),
                        "WebSocket parser backlog; delivery is delayed"
                    );
                    last_warning = Some(Instant::now());
                }
                let result = parser.parse(text.as_bytes());
                drop(text);
                match result {
                    Ok(messages) => {
                        for message in messages {
                            if shared.stop.load(Ordering::Acquire) {
                                break;
                            }
                            drop(sender.send(message));
                        }
                    }
                    Err(error) => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!("Failed to parse subscribed WebSocket message");
                        drop(error);
                        if parser.terminate_on_error() {
                            break;
                        }
                    }
                }
            }
        }
    }
    // Cancellation may leave queued frames. Drop them (and fence senders) now rather
    // than retaining their allocations until the socket task drops its producer.
    while let Ok(work) = consumer.pop() {
        if let Work::Text { text, .. } = work {
            shared.bytes.fetch_sub(text.len(), Ordering::Release);
        }
    }
    // These resources must be gone before the enclosing Exit guard signals completion.
    drop((consumer, shared, parser, sender));
}

#[cfg(test)]
#[path = "parser_tests.rs"]
mod tests;
