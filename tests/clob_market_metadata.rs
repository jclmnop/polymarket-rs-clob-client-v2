#![cfg(feature = "clob")]

use chrono::{DateTime, Utc};
use polymarket_client_sdk_v2::clob::types::response::{ClobMarketInfoResponse, ClobMarketRewards};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

fn minimal_market() -> Value {
    json!({"c": "0x0000000000000000000000000000000000000000000000000000000000000001", "mts": 0.001})
}

fn current_market() -> Value {
    let mut value = minimal_market();
    value["ao"] = json!(true);
    value["aot"] = json!("2026-09-22T09:07:21Z");
    value["itode"] = json!(true);
    value["r"] = json!({"ma": 4.5, "mi": 50, "moas": 30});
    value["v"] = json!("v1");
    value
}

#[test]
fn current_market_status_and_rewards_deserialize() -> anyhow::Result<()> {
    let market: ClobMarketInfoResponse = serde_json::from_value(current_market())?;
    assert_eq!(market.accepting_orders, Some(true));
    assert_eq!(
        market.accepting_order_timestamp,
        Some(DateTime::parse_from_rfc3339("2026-09-22T09:07:21Z")?.with_timezone(&Utc))
    );
    assert_eq!(market.taker_order_delay_enabled, Some(true));
    assert_eq!(market.version.as_deref(), Some("v1"));
    let rewards = market.rewards.unwrap();
    assert_eq!(rewards.min_size, Some(dec!(50)));
    assert_eq!(rewards.max_spread, Some(dec!(4.5)));
    assert_eq!(rewards.moas, Some(dec!(30)));
    Ok(())
}

#[test]
fn omitted_and_null_optional_metadata_remain_supported() -> anyhow::Result<()> {
    let absent: ClobMarketInfoResponse = serde_json::from_value(minimal_market())?;
    assert_eq!(absent.accepting_orders, None);
    assert_eq!(absent.accepting_order_timestamp, None);
    assert_eq!(absent.taker_order_delay_enabled, None);
    assert_eq!(absent.rewards, None);
    assert_eq!(absent.version, None);
    let mut value = minimal_market();
    for key in ["ao", "aot", "r", "v", "itode"] {
        value[key] = Value::Null;
    }
    assert_eq!(
        serde_json::from_value::<ClobMarketInfoResponse>(value)?,
        absent
    );
    Ok(())
}

#[test]
fn sparse_rewards_and_future_versions_are_preserved() -> anyhow::Result<()> {
    let mut value = minimal_market();
    value["r"] = json!({});
    value["ao"] = json!(false);
    value["itode"] = json!(false);
    value["v"] = json!("v3");
    let market: ClobMarketInfoResponse = serde_json::from_value(value.clone())?;
    assert_eq!(market.accepting_orders, Some(false));
    assert_eq!(market.taker_order_delay_enabled, Some(false));
    assert_eq!(market.version.as_deref(), Some("v3"));
    assert_eq!(market.rewards, Some(ClobMarketRewards::default()));
    value["r"] = json!({"moas": 4});
    let market: ClobMarketInfoResponse = serde_json::from_value(value)?;
    let rewards = market.rewards.unwrap();
    assert_eq!(rewards.moas, Some(dec!(4)));
    assert_eq!(rewards.min_size, None);
    assert_eq!(rewards.max_spread, None);
    Ok(())
}

#[cfg(feature = "tracing")]
#[test]
fn metadata_is_not_reported_as_unknown_but_new_fields_still_are() -> anyhow::Result<()> {
    let mut value = current_market();
    let mut ignored = Vec::new();
    let _: Option<ClobMarketInfoResponse> =
        serde_ignored::deserialize(value.clone(), |path| ignored.push(path.to_string()))?;
    assert!(ignored.is_empty(), "unexpected unknown fields: {ignored:?}");
    value["r"]["futureField"] = json!(true);
    let _: Option<ClobMarketInfoResponse> =
        serde_ignored::deserialize(value, |path| ignored.push(path.to_string()))?;
    assert_eq!(ignored.len(), 1);
    assert!(ignored[0].ends_with("futureField"));
    Ok(())
}
