//! End-to-end interest filtering, including result destruction; fixture creation is untimed.
//! Run: `cargo bench --features clob,ws --bench parse_interest`
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use polymarket_client_sdk_v2::clob::ws::{
    interest::MessageInterest, types::response::parse_if_interested,
};
use std::{hint::black_box, time::Duration};

#[path = "support/interest.rs"]
mod support;

fn interest_filter(c: &mut Criterion) {
    let mut group = c.benchmark_group("interest_filter");
    group.sample_size(30);
    group.warm_up_time(Duration::from_millis(500));
    group.measurement_time(Duration::from_secs(2));
    for levels in [100, 1000] {
        let single = support::book_snapshot(levels);
        let batch = format!("[{single},{single}]");
        for (shape, frame, count) in [("single", &single, 1), ("batch_two", &batch, 2)] {
            group.throughput(Throughput::Bytes(frame.len() as u64));
            for (mode, interest, expected) in [
                ("skip", MessageInterest::PRICE_CHANGE, 0),
                ("decode", MessageInterest::BOOK, count),
            ] {
                // Verify both paths consume the same input and return identical typed payloads.
                let previous = support::previous_parse_if_interested(frame.as_bytes(), &interest)
                    .expect("baseline");
                let current = parse_if_interested(frame.as_bytes(), &interest).expect("current");
                assert_eq!(current.len(), expected, "fixture count must match its mask");
                assert_eq!(
                    format!("{previous:?}"),
                    format!("{current:?}"),
                    "both parsers must produce identical payloads"
                );
                let scenario = format!("{shape}_{mode}_{levels}_levels");
                group.bench_with_input(
                    BenchmarkId::new("previous_value", &scenario),
                    frame,
                    |b, frame| {
                        b.iter(|| {
                            drop(black_box(
                                support::previous_parse_if_interested(
                                    black_box(frame.as_bytes()),
                                    black_box(&interest),
                                )
                                .expect("baseline"),
                            ));
                        });
                    },
                );
                group.bench_with_input(
                    BenchmarkId::new("borrowed_raw", &scenario),
                    frame,
                    |b, frame| {
                        b.iter(|| {
                            drop(black_box(
                                parse_if_interested(
                                    black_box(frame.as_bytes()),
                                    black_box(&interest),
                                )
                                .expect("current"),
                            ));
                        });
                    },
                );
            }
        }
    }
    group.finish();
}

criterion_group!(benches, interest_filter);
criterion_main!(benches);
