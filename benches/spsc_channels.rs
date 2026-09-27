//! Cross-thread ownership handoff: rtrb + event-listener versus bounded Tokio mpsc.
//! Run: `cargo bench --bench spsc_channels` (no SDK features or network required).
//!
//! Both have one producer, one sleeping-capable consumer, and the same capacity.
//! Payloads are preallocated owned buffers (256 B / 64 KiB), moved, never cloned.
//! Like a WebSocket text buffer, only the buffer handle crosses the queue; these
//! are NOT memory-bandwidth or JSON-parsing benchmarks. Similar timings across
//! payload sizes are therefore expected. The consumer checks ordering/length
//! and black-boxes the bytes, but does not scan the whole payload.
//!
//! `burst` reports time for 1,024 messages and throughput in messages/second.
//! `handoff` reports one-way time with one message in flight, NOT round-trip/2.
//! It includes clock/checking overhead and OS scheduling, but does not guarantee
//! that the receiver has parked before every send, nor measure latency tails.
//! No Tokio runtime is involved: `try_send` is the same non-awaiting entry point
//! an async socket reader would use; the receiver runs on a standard thread.
//!
//! Each Criterion timing call creates one worker and reuses the same payloads.
//! Setup, allocation, buffer-return acknowledgements, joining, and payload drops
//! are excluded from reported time. The receiver timestamps completion before
//! returning the buffers over an identical std channel for both implementations.
//! When saturated, BOTH producers retry with `yield_now`: benchmark load generation,
//! not a proposed overflow policy for the SDK. rtrb notifies after every push and
//! registers/rechecks before sleeping; it is not an unfair busy-polling baseline.
//! Threads are unpinned: compare repeated runs on an otherwise idle machine.

use std::{
    hint::black_box,
    sync::{Arc, Barrier, mpsc as std_mpsc},
    thread,
    time::{Duration, Instant},
};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use event_listener::{Event, Listener as _, listener};
use rtrb::{PushError, RingBuffer};
use tokio::sync::mpsc;

const CAPACITY: usize = 256;
const BURST: usize = 1_024;

struct Payload {
    sequence: usize,
    bytes: Vec<u8>,
}

fn rtrb_channel() -> (impl FnMut(Payload), impl FnMut() -> Payload + Send) {
    let (mut producer, mut consumer) = RingBuffer::new(CAPACITY);
    let ready = Arc::new(Event::new());
    let consumer_ready = Arc::clone(&ready);
    (
        move |mut payload| loop {
            match producer.push(payload) {
                Ok(()) => {
                    ready.notify(1);
                    break;
                }
                Err(PushError::Full(returned)) => {
                    payload = returned;
                    thread::yield_now();
                }
            }
        },
        move || loop {
            if let Ok(payload) = consumer.pop() {
                return payload;
            }
            listener!(consumer_ready => wake);
            // An enqueue between the first pop and registration must not be lost.
            if let Ok(payload) = consumer.pop() {
                return payload;
            }
            wake.wait();
        },
    )
}

fn tokio_channel() -> (impl FnMut(Payload), impl FnMut() -> Payload + Send) {
    let (sender, mut receiver) = mpsc::channel(CAPACITY);
    (
        move |mut payload| loop {
            match sender.try_send(payload) {
                Ok(()) => break,
                Err(mpsc::error::TrySendError::Full(returned)) => {
                    payload = returned;
                    thread::yield_now();
                }
                Err(mpsc::error::TrySendError::Closed(_)) => panic!("consumer exited early"),
            }
        },
        move || receiver.blocking_recv().expect("producer exited early"),
    )
}

fn measure<const N: usize>(
    iterations: u64,
    payload_bytes: usize,
    mut send: impl FnMut(Payload),
    mut receive: impl FnMut() -> Payload + Send + 'static,
) -> Duration {
    let mut payloads: [Payload; N] = std::array::from_fn(|sequence| Payload {
        sequence,
        bytes: vec![b'x'; payload_bytes],
    });
    let ready = Arc::new(Barrier::new(2));
    let worker_ready = Arc::clone(&ready);
    let (return_tx, return_rx) = std_mpsc::sync_channel(1);
    let worker = thread::spawn(move || {
        worker_ready.wait();
        for _ in 0..iterations {
            // Fixed-size bookkeeping: no Vec allocation per batch or per message.
            let received: [Payload; N] = std::array::from_fn(|sequence| {
                let payload = receive();
                assert_eq!(payload.sequence, sequence, "channel must preserve FIFO");
                assert_eq!(payload.bytes.len(), payload_bytes, "payload size changed");
                black_box(payload.bytes.as_slice());
                payload
            });
            let finished = Instant::now();
            return_tx
                .send((finished, received))
                .expect("return buffers");
        }
    });

    ready.wait();
    let mut elapsed = Duration::ZERO;
    for _ in 0..iterations {
        let started = Instant::now();
        for payload in payloads {
            send(payload);
        }
        let (finished, returned) = return_rx.recv().expect("receive buffers");
        elapsed += finished.duration_since(started);
        payloads = returned;
    }
    worker.join().expect("consumer panicked");
    elapsed
}

fn benchmark<const N: usize>(c: &mut Criterion, name: &str) {
    let mut group = c.benchmark_group(name);
    group.sample_size(30);
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));
    group.throughput(Throughput::Elements(N as u64));
    for (label, bytes) in [("256B", 256), ("64KiB", 64 * 1_024)] {
        group.bench_function(BenchmarkId::new("rtrb_event_listener", label), |b| {
            b.iter_custom(|iterations| {
                let (send, receive) = rtrb_channel();
                measure::<N>(iterations, bytes, send, receive)
            });
        });
        group.bench_function(BenchmarkId::new("tokio_mpsc", label), |b| {
            b.iter_custom(|iterations| {
                let (send, receive) = tokio_channel();
                measure::<N>(iterations, bytes, send, receive)
            });
        });
    }
    group.finish();
}

fn channels(c: &mut Criterion) {
    benchmark::<BURST>(c, "spsc/burst");
    benchmark::<1>(c, "spsc/handoff");
}

criterion_group!(benches, channels);
criterion_main!(benches);
