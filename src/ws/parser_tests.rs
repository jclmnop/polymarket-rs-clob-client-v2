#![allow(
    clippy::unwrap_used,
    reason = "Assertions in bounded parser worker tests"
)]

use std::sync::{Mutex, mpsc};
use std::time::Duration;

use serde_json::Value;

use super::*;

const LIMIT: Duration = Duration::from_secs(3);

struct Parser;
impl MessageParser<Value> for Parser {
    fn parse(&self, bytes: &[u8]) -> crate::Result<Vec<Value>> {
        let value = serde_json::from_slice(bytes)?;
        Ok(match value {
            Value::Array(values) => values,
            value => vec![value],
        })
    }
}

struct GatedParser {
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<mpsc::Receiver<()>>,
}

impl MessageParser<Value> for GatedParser {
    fn parse(&self, bytes: &[u8]) -> crate::Result<Vec<Value>> {
        if let Some(entered) = self.entered.lock().unwrap().take() {
            entered.send(()).unwrap();
            self.release.lock().unwrap().recv_timeout(LIMIT).unwrap();
        }
        Parser.parse(bytes)
    }
}

fn gate() -> (GatedParser, oneshot::Receiver<()>, mpsc::Sender<()>) {
    let (entered, started) = oneshot::channel();
    let (release, wait) = mpsc::channel();
    (
        GatedParser {
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(wait),
        },
        started,
        release,
    )
}

#[tokio::test]
async fn fences_preserve_fifo_and_worker_wakes_repeatedly() {
    let (sender, mut receiver) = broadcast::channel(8);
    let mut worker = ParserWorker::spawn(&Config::default(), Parser, sender).unwrap();
    for _ in 0..500 {
        worker.enqueue("1".into()).unwrap();
        worker.enqueue("[2,3]".into()).unwrap();
        worker.enqueue("invalid JSON".into()).unwrap();
        worker.enqueue("4".into()).unwrap();
        worker.drain(LIMIT).await.unwrap();
        for expected in 1..=4 {
            assert_eq!(receiver.try_recv().unwrap(), expected, "FIFO order changed");
        }
        assert_eq!(
            worker.shared.bytes.load(Ordering::Acquire),
            0,
            "byte charge leaked"
        );
    }
    worker.shutdown(LIMIT).await.unwrap();
    assert!(
        receiver.recv().await.is_err(),
        "shutdown must close subscribers"
    );
}

#[tokio::test]
async fn frame_limit_keeps_a_control_slot_even_when_full() {
    let (parser, entered, release) = gate();
    let mut config = Config::default();
    config.parser_queue_capacity = 1;
    let (sender, mut receiver) = broadcast::channel(8);
    let mut worker = ParserWorker::spawn(&config, parser, sender).unwrap();
    worker.enqueue("1".into()).unwrap();
    timeout(LIMIT, entered).await.unwrap().unwrap();
    worker.enqueue("2".into()).unwrap();
    assert!(
        matches!(
            worker.enqueue("3".into()),
            Err(WsError::ParserQueueFull { .. })
        ),
        "must not overwrite a full queue"
    );
    {
        let drain = worker.drain(LIMIT);
        tokio::pin!(drain);
        assert!(
            timeout(Duration::from_millis(20), &mut drain)
                .await
                .is_err(),
            "fence must wait for parsing/publication"
        );
        release.send(()).unwrap();
        drain.await.unwrap();
    }
    assert_eq!(receiver.try_recv().unwrap(), 1, "current frame was lost");
    assert_eq!(receiver.try_recv().unwrap(), 2, "queued frame was lost");
    worker.shutdown(LIMIT).await.unwrap();
}

#[tokio::test]
async fn byte_limit_includes_the_frame_being_parsed_and_releases_capacity() {
    let (parser, entered, release) = gate();
    let mut config = Config::default();
    config.parser_queue_max_bytes = 2;
    let (sender, mut receiver) = broadcast::channel(8);
    let mut worker = ParserWorker::spawn(&config, parser, sender).unwrap();
    worker.enqueue("1".into()).unwrap();
    timeout(LIMIT, entered).await.unwrap().unwrap();
    assert!(
        matches!(
            worker.enqueue("22".into()),
            Err(WsError::ParserQueueFull {
                queued_bytes: 1,
                ..
            })
        ),
        "in-flight bytes must remain charged"
    );
    release.send(()).unwrap();
    worker.drain(LIMIT).await.unwrap();
    worker.enqueue("22".into()).unwrap();
    worker.drain(LIMIT).await.unwrap();
    assert_eq!(receiver.try_recv().unwrap(), 1, "first message changed");
    assert_eq!(receiver.try_recv().unwrap(), 22, "budget was not released");
    worker.shutdown(LIMIT).await.unwrap();
}

#[tokio::test]
async fn idle_worker_is_woken_by_drop_and_does_not_retain_broadcast() {
    for _ in 0..20 {
        let (sender, mut receiver) = broadcast::channel(1);
        let worker = ParserWorker::spawn(&Config::default(), Parser, sender).unwrap();
        let mut exited = worker.exit_receiver();
        drop(worker);
        timeout(LIMIT, exited.wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
        assert!(
            receiver.recv().await.is_err(),
            "worker retained its broadcast sender"
        );
    }
}

#[tokio::test]
async fn aborting_owner_during_parse_prevents_late_publication() {
    let (parser, entered, release) = gate();
    let (sender, mut receiver) = broadcast::channel(8);
    let mut worker = ParserWorker::spawn(&Config::default(), parser, sender).unwrap();
    let mut exited = worker.exit_receiver();
    worker.enqueue("1".into()).unwrap();
    timeout(LIMIT, entered).await.unwrap().unwrap();
    let owner = tokio::spawn(async move {
        let _worker = worker;
        std::future::pending::<()>().await;
    });
    owner.abort();
    assert!(owner.await.is_err(), "owner must be aborted");
    release.send(()).unwrap();
    timeout(LIMIT, exited.wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    assert!(
        receiver.recv().await.is_err(),
        "aborted parsing must not publish late messages"
    );
}

struct PanicParser;
impl MessageParser<Value> for PanicParser {
    fn parse(&self, _: &[u8]) -> crate::Result<Vec<Value>> {
        panic!("fixture parser panic")
    }
}

#[tokio::test]
async fn parser_panic_is_observable_and_closes_subscribers() {
    let (sender, mut receiver) = broadcast::channel(1);
    let mut worker = ParserWorker::spawn(&Config::default(), PanicParser, sender).unwrap();
    let mut exited = worker.exit_receiver();
    worker.enqueue("1".into()).unwrap();
    timeout(LIMIT, exited.wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(worker.enqueue("2".into()), Err(WsError::ParserWorkerFailed)),
        "failed worker must reject input"
    );
    assert!(
        matches!(
            worker.shutdown(LIMIT).await,
            Err(WsError::ParserWorkerFailed)
        ),
        "panic must be reported"
    );
    assert!(
        receiver.recv().await.is_err(),
        "panic must close the broadcast"
    );
}

#[tokio::test]
async fn drain_timeout_is_bounded() {
    let (parser, entered, release) = gate();
    let (sender, _) = broadcast::channel(1);
    let mut worker = ParserWorker::spawn(&Config::default(), parser, sender).unwrap();
    worker.enqueue("1".into()).unwrap();
    timeout(LIMIT, entered).await.unwrap().unwrap();
    assert!(
        matches!(
            worker.drain(Duration::from_millis(20)).await,
            Err(WsError::ParserDrainTimeout)
        ),
        "stalled parser must not prevent termination"
    );
    release.send(()).unwrap();
    worker.shutdown(LIMIT).await.unwrap();
}

#[test]
fn invalid_limits_are_rejected_before_spawning() {
    for (frames, bytes, duration) in [
        (0, 1, LIMIT),
        (1, 0, LIMIT),
        (usize::MAX, 1, LIMIT),
        (1, 1, Duration::ZERO),
    ] {
        let mut config = Config::default();
        config.parser_queue_capacity = frames;
        config.parser_queue_max_bytes = bytes;
        config.parser_drain_timeout = duration;
        let (sender, _) = broadcast::channel(1);
        assert!(
            ParserWorker::spawn(&config, Parser, sender).is_err(),
            "invalid limits must not spawn a worker"
        );
    }
}
