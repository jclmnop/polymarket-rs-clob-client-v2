#![cfg(all(feature = "clob", feature = "ws"))]
#![allow(
    clippy::print_stdout,
    reason = "This isolated test reports per-parser allocation measurements"
)]
use polymarket_client_sdk_v2::clob::ws::{
    interest::MessageInterest, types::response::parse_if_interested,
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    hint::black_box,
};

#[path = "../benches/support/interest.rs"]
mod support;

#[derive(Clone, Copy, Debug, Default)]
struct Counts {
    calls: usize,
    requested_bytes: usize,
}
thread_local! {
    // Const TLS avoids initialization allocations. Count only this thread and only the parse.
    static COUNTS: Cell<Option<Counts>> = const { Cell::new(None) };
}

fn allocated(bytes: usize) {
    let _: Result<(), std::thread::AccessError> = COUNTS.try_with(|slot| {
        if let Some(mut counts) = slot.get() {
            counts.calls = counts.calls.saturating_add(1);
            counts.requested_bytes = counts.requested_bytes.saturating_add(bytes);
            slot.set(Some(counts));
        }
    });
}

struct CountedSystem;
// SAFETY: all allocations/deallocations are delegated unchanged to System. Bookkeeping uses
// const-initialized, non-allocating TLS and saturating counters; it cannot unwind or recurse.
unsafe impl GlobalAlloc for CountedSystem {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        allocated(layout.size());
        // SAFETY: the allocator caller supplies System's required valid Layout.
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        allocated(layout.size());
        // SAFETY: forwarded Layout and zeroed-allocation semantics are unchanged.
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        allocated(new_size);
        // SAFETY: pointer, original layout and new size are forwarded unchanged.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: pointer and matching layout are forwarded unchanged to their allocator.
        unsafe { System.dealloc(ptr, layout) }
    }
}
#[global_allocator]
static ALLOCATOR: CountedSystem = CountedSystem;

fn measure<F: FnOnce()>(run: F) -> Counts {
    COUNTS.with(|slot| slot.set(Some(Counts::default())));
    run();
    COUNTS.with(|slot| slot.replace(None).expect("counting enabled"))
}

#[test]
fn skipped_book_allocations_do_not_scale_with_depth() {
    let mut skip_counts = Vec::new();
    for levels in [100, 1000] {
        let single = support::book_snapshot(levels);
        let batch = format!("[{single},{single}]");
        for (shape, frame, count) in [("single", single, 1), ("batch_two", batch, 2)] {
            for (mode, interest, expected) in [
                ("skip", MessageInterest::PRICE_CHANGE, 0),
                ("decode", MessageInterest::BOOK, count),
            ] {
                // Warm both paths, outside the counted region. No tracing subscriber is installed.
                drop(
                    support::previous_parse_if_interested(frame.as_bytes(), &interest)
                        .expect("baseline"),
                );
                drop(parse_if_interested(frame.as_bytes(), &interest).expect("current"));
                let previous = measure(|| {
                    let messages = support::previous_parse_if_interested(
                        black_box(frame.as_bytes()),
                        &interest,
                    )
                    .expect("baseline");
                    assert_eq!(messages.len(), expected);
                    drop(black_box(messages));
                });
                let current = measure(|| {
                    let messages = parse_if_interested(black_box(frame.as_bytes()), &interest)
                        .expect("current");
                    assert_eq!(messages.len(), expected);
                    drop(black_box(messages));
                });
                println!(
                    "ALLOC levels={levels} shape={shape} mode={mode} frame_bytes={} previous_calls={} previous_bytes={} raw_calls={} raw_bytes={}",
                    frame.len(),
                    previous.calls,
                    previous.requested_bytes,
                    current.calls,
                    current.requested_bytes
                );
                assert!(
                    current.calls < previous.calls,
                    "allocation count must improve"
                );
                assert!(
                    current.requested_bytes < previous.requested_bytes,
                    "allocated bytes must improve"
                );
                if mode == "skip" {
                    // Constant-size scan stack is allowed; per-level or full-payload buffers are not.
                    assert!(
                        current.calls <= 4 && current.requested_bytes <= 64,
                        "unexpected skip allocation: {current:?}"
                    );
                    skip_counts.push((shape, current.calls, current.requested_bytes));
                }
            }
        }
    }
    assert_eq!(
        &skip_counts[..2],
        &skip_counts[2..],
        "skipped allocation must not grow with book depth"
    );
}
