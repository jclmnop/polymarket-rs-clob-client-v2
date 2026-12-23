#![cfg(all(feature = "gamma", feature = "clob", feature = "ws"))]

use polymarket_client_sdk_v2::{
    clob::{
        types::response::{ClobMarketInfoResponse, MarketResponse},
        ws::{
            BookUpdate, PriceChange, WsMessage,
            continuity::{BookContinuity, Loss, State},
            interest::MessageInterest,
            types::response::parse_if_interested,
        },
    },
    gamma::types::response::Market,
    types::{Decimal, MarketProtocol},
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Pair {
    gamma: Market,
    clob: ClobMarketInfoResponse,
    market: MarketResponse,
}

const OPEN: &str = include_str!("fixtures/nex/open.json");
const OPEN_WS: &[u8] = include_bytes!("fixtures/nex/open-ws.json");
const OVERLAP_WS: &[u8] = include_bytes!("fixtures/nex/overlap-ws.json");

#[test]
fn public_markets_match_by_outcome_not_order() -> anyhow::Result<()> {
    for (raw, protocol, settled) in [
        (
            include_str!("fixtures/nex/legacy.json"),
            MarketProtocol::Ctf,
            true,
        ),
        (
            include_str!("fixtures/nex/closed.json"),
            MarketProtocol::Position,
            true,
        ),
        (
            include_str!("fixtures/nex/overlap.json"),
            MarketProtocol::Position,
            false,
        ),
        (OPEN, MarketProtocol::Position, false),
    ] {
        let Pair {
            mut gamma,
            mut clob,
            market,
        } = serde_json::from_str(raw)?;
        assert_eq!(gamma.validate_clob(&clob)?, protocol);
        assert_eq!(market.version, gamma.version);
        assert_eq!(market.condition_id, gamma.condition_id);
        assert_eq!(market.closed, settled);
        assert_eq!(
            market.tokens.iter().filter(|t| t.winner).count(),
            usize::from(settled)
        );
        assert_eq!(
            gamma.protocol_resolution_status()? == Some("resolved"),
            settled
        );
        assert_eq!(
            gamma.end_date.unwrap() - gamma.event_start_time.unwrap(),
            chrono::Duration::seconds(300)
        );
        clob.tokens.reverse();
        assert_eq!(gamma.validate_clob(&clob)?, protocol);
        gamma.outcomes.as_mut().unwrap().reverse();
        assert!(gamma.validate_clob(&clob).is_err());
        match protocol {
            MarketProtocol::Ctf => gamma.clob_token_ids.as_mut().unwrap().reverse(),
            MarketProtocol::Position => gamma.position_ids.as_mut().unwrap().reverse(),
            _ => unreachable!(),
        }
        assert_eq!(gamma.validate_clob(&clob)?, protocol);
        gamma.condition_id = None;
        assert!(gamma.validate_clob(&clob).is_err());
    }
    Ok(())
}

#[test]
fn reject_malformed_position_ids_and_ambiguous_protocol() -> anyhow::Result<()> {
    let raw: Value = serde_json::from_str(OPEN)?;
    for ids in [
        json!(["0x01", "2"]),
        json!([1, 2]),
        json!("[]"),
        json!(["-1", "2"]),
        json!(["2", ""]),
        json!(["1", "9".repeat(100)]),
    ] {
        let mut g = raw["gamma"].clone();
        g["positionIds"] = ids;
        assert!(serde_json::from_value::<Market>(g).is_err());
    }
    for ids in [
        Value::Null,
        json!([]),
        json!(["1"]),
        json!(["1", "1"]),
        json!(["0", "1"]),
    ] {
        let mut g = raw["gamma"].clone();
        g["positionIds"] = ids;
        assert!(
            serde_json::from_value::<Market>(g)?
                .trading_assets()
                .is_err()
        );
    }
    let mut g: Market = serde_json::from_value(raw["gamma"].clone())?;
    for v in [None, Some("v3".to_owned())] {
        g.version = v;
        assert!(g.trading_assets().is_err());
    }
    Ok(())
}

fn input(raw: &[u8]) -> (BookContinuity, BookUpdate, BookUpdate, PriceChange) {
    let messages = parse_if_interested(raw, &MessageInterest::MARKET).unwrap();
    let [
        WsMessage::Book(a),
        WsMessage::Book(b),
        WsMessage::PriceChange(c),
        WsMessage::LastTradePrice(_),
        WsMessage::BestBidAsk(_),
        ..,
    ] = messages.as_slice()
    else {
        panic!("public frame lost")
    };
    assert_eq!(a.hash.as_deref(), Some(""));
    assert_eq!(a.epoch, c.price_changes[0].epoch);
    let mut guard = BookContinuity::new(a.market, 7, &[a.asset_id, b.asset_id]).unwrap();
    guard.snapshot(7, a).unwrap();
    guard.snapshot(7, b).unwrap();
    (guard, a.clone(), b.clone(), c.clone())
}

#[test]
fn snapshot_overlap_and_duplicate_conflicts_are_distinct() {
    let (mut guard, a, b, mut batch) = input(OVERLAP_WS);
    assert!(batch.price_changes[0].seq < a.seq);
    guard.filter(7, &mut batch).unwrap();
    assert!(batch.price_changes.is_empty());
    let (mut guard, a, b2, batch) = input(OPEN_WS);
    assert_ne!(b.asset_id, b2.asset_id);
    let mut first = batch.clone();
    guard.filter(7, &mut first).unwrap();
    assert_eq!(first.price_changes.len(), 2);
    let mut restored: BookContinuity =
        serde_json::from_slice(&serde_json::to_vec(&guard).unwrap()).unwrap();
    restored.filter(7, &mut first).unwrap();
    assert!(first.price_changes.is_empty());
    let mut conflict = batch;
    conflict.price_changes[0].size = Some(Decimal::ZERO);
    assert_eq!(restored.filter(7, &mut conflict), Err(Loss::Conflict));
    assert_eq!(restored.state(a.asset_id), State::Missing);
    assert_eq!(restored.state(b2.asset_id), State::Missing);
}

#[test]
fn atomic_gap_bad_epoch_and_missing_cursor_clear_both_assets() {
    for case in 0..4 {
        let (mut guard, a, b, mut batch) = input(OPEN_WS);
        let mut bad = batch.price_changes[0].clone();
        bad.seq = Some(bad.seq.unwrap() + 1);
        match case {
            0 => bad.seq = Some(bad.seq.unwrap() + 1),
            1 => bad.epoch = Some(uuid::Uuid::nil()),
            2 => bad.seq = None,
            _ => bad.size = None,
        }
        batch.price_changes.push(bad);
        assert!(guard.filter(7, &mut batch).is_err());
        assert!(batch.price_changes.is_empty());
        for id in [a.asset_id, b.asset_id] {
            assert_eq!(guard.state(id), State::Missing);
        }
        assert!(matches!(guard.snapshot(7, &a), Ok(State::Verified { .. })));
    }
}

#[test]
fn generation_and_unnumbered_reseed() {
    let (mut guard, mut a, _, mut batch) = input(OPEN_WS);
    let before = guard.state(a.asset_id);
    assert_eq!(
        guard.filter(6, &mut batch.clone()),
        Err(Loss::OldGeneration)
    );
    assert_eq!(guard.state(a.asset_id), before);
    a.seq = Some(0);
    assert!(matches!(
        guard.snapshot(7, &a),
        Ok(State::Verified { seq: 0, .. })
    ));
    a.seq = None;
    a.epoch = None;
    assert_eq!(guard.snapshot(7, &a), Ok(State::Unverified));
    guard.filter(7, &mut batch).unwrap();
    assert!(matches!(
        guard.state(a.asset_id),
        State::Verified { seq: 9430, .. }
    ));
    guard.invalidate();
    assert_eq!(guard.filter(7, &mut batch), Err(Loss::MissingSnapshot));
}

/// Optional read-only check on the current and following markets. No account or signer.
#[tokio::test]
#[ignore = "requires access to public Polymarket HTTPS and WSS endpoints"]
async fn public_windows() -> anyhow::Result<()> {
    use futures::StreamExt as _;
    use polymarket_client_sdk_v2::{
        clob,
        gamma::{self, types::request::MarketBySlugRequest},
    };
    use std::time::Duration;
    let _provider = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let api = gamma::Client::default();
    let clob = clob::Client::default();
    let start = chrono::Utc::now().timestamp().div_euclid(300) * 300;
    for t in [start, start + 300] {
        let slug = format!("btc-updown-5m-{t}");
        let market = api
            .market_by_slug(&MarketBySlugRequest::builder().slug(&slug).build())
            .await?;
        let condition = market.condition_id.expect("condition");
        let info = clob.clob_market_info(&condition.to_string()).await?;
        assert_eq!(market.validate_clob(&info)?, MarketProtocol::Position);
        assert_eq!(
            market.crypto_market_config_id.as_deref(),
            Some("btc-5m-twap-60")
        );
        let (_, ids) = market.trading_assets()?;
        let client = clob::ws::Client::default();
        let mut stream = Box::pin(client.subscribe_market_session(ids.to_vec(), true, None)?);
        let mut guard = BookContinuity::new(condition, 1, ids).unwrap();
        let mut books = 0_usize;
        let mut levels = 0_usize;
        let mut trades = 0_usize;
        tokio::time::timeout(Duration::from_secs(35), async {
            while let Some(event) = stream.next().await {
                match event? {
                    WsMessage::Book(book) => {
                        guard
                            .snapshot(1, &book)
                            .map_err(|loss| anyhow::anyhow!("{loss:?}"))?;
                        books += 1;
                    }
                    WsMessage::PriceChange(mut batch) => {
                        guard
                            .filter(1, &mut batch)
                            .map_err(|loss| anyhow::anyhow!("{loss:?}"))?;
                        levels += batch.price_changes.len();
                    }
                    WsMessage::LastTradePrice(_) => trades += 1,
                    _ => (),
                }
                if levels >= 64
                    && ids
                        .iter()
                        .all(|&id| matches!(guard.state(id), State::Verified { .. }))
                {
                    return anyhow::Ok(());
                }
            }
            anyhow::bail!("early end")
        })
        .await??;
        println!(
            "{slug} verified {books} snapshots, {levels} changes, {trades} trades, delay {:?}",
            info.taker_order_delay_enabled
        );
    }
    Ok(())
}
