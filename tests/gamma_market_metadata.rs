#![cfg(feature = "gamma")]

use polymarket_client_sdk_v2::gamma::types::response::{CryptoMarketConfig, Market};
use rust_decimal_macros::dec;
use serde_json::{Value, json};

fn market_json() -> Value {
    json!({
        "id": "123",
        "$schema": "https://gamma-api.polymarket.com/schemas/Market.json",
        "comboStatus": "disabled",
        "resolutionMechanism": "oracle",
        "fallbackResolutionType": "none",
        "tradingEligible": true,
        "cryptoMarketConfig": {
            "id": "btc-5m-twap-60", "asset": "btc", "duration": "5m",
            "twapEnabled": true, "twapLookbackSeconds": 60
        },
        "cryptoMarketConfigId": "btc-5m-twap-60",
        "events": [{"id": "456", "version": "v1", "eventMetadata": {
            "priceToBeat": 86_261.373_922_297_18, "finalPrice": 86_248.416_459_831_61,
            "futureMetadata": {"nested": [true, null, "value"]}
        }}],
        "feeSchedule": {"exponent": 1, "rate": 0.07, "rebateRate": 0.2, "takerOnly": true},
        "feeType": "crypto_fees_v2",
        "version": "v1"
    })
}

#[test]
fn current_market_metadata_round_trips() -> anyhow::Result<()> {
    let input = market_json();
    let market: Market = serde_json::from_value(input.clone())?;
    assert_eq!(market.schema.as_deref(), input["$schema"].as_str());
    assert_eq!(market.version.as_deref(), Some("v1"));
    assert_eq!(market.combo_status.as_deref(), Some("disabled"));
    assert_eq!(
        market.crypto_market_config_id.as_deref(),
        Some("btc-5m-twap-60")
    );
    assert_eq!(market.fee_type.as_deref(), Some("crypto_fees_v2"));
    assert_eq!(market.resolution_mechanism.as_deref(), Some("oracle"));
    assert_eq!(market.fallback_resolution_type.as_deref(), Some("none"));
    assert_eq!(market.trading_eligible, Some(true));
    let config = market.crypto_market_config.as_ref().unwrap();
    assert_eq!(config.id, "btc-5m-twap-60");
    assert_eq!(config.asset, "btc");
    assert_eq!(config.duration, "5m");
    assert!(config.twap_enabled);
    assert_eq!(config.twap_lookback_seconds, Some(60));
    let fees = market.fee_schedule.as_ref().unwrap();
    assert_eq!(fees.exponent, dec!(1));
    assert_eq!(fees.rate, dec!(0.07));
    assert_eq!(fees.rebate_rate, dec!(0.2));
    assert!(fees.taker_only);
    assert_eq!(
        market.events.as_ref().unwrap()[0].version.as_deref(),
        Some("v1")
    );
    assert_eq!(
        serde_json::from_value::<Market>(serde_json::to_value(&market)?)?,
        market
    );
    Ok(())
}

#[test]
fn omitted_and_null_metadata_remain_optional() -> anyhow::Result<()> {
    let expected = Market::builder().id("123".to_owned()).build();
    assert_eq!(
        serde_json::from_value::<Market>(json!({"id": "123"}))?,
        expected
    );
    assert_eq!(
        serde_json::from_value::<Market>(json!({
            "id": "123", "$schema": null, "version": null, "comboStatus": null,
            "cryptoMarketConfig": null, "cryptoMarketConfigId": null,
            "feeSchedule": null, "feeType": null,
            "resolutionMechanism": null, "fallbackResolutionType": null, "tradingEligible": null
        }))?,
        expected
    );
    Ok(())
}

#[test]
fn config_without_twap_lookback_is_supported() -> anyhow::Result<()> {
    let config: CryptoMarketConfig = serde_json::from_value(json!({
        "$schema": "https://gamma-api.polymarket.com/schemas/CryptoMarketConfig.json",
        "id": "btc-5m", "asset": "btc", "duration": "5m", "twapEnabled": false
    }))?;
    assert!(!config.twap_enabled);
    assert_eq!(config.twap_lookback_seconds, None);
    assert!(config.schema.is_some());
    Ok(())
}

#[test]
fn fractional_exponents_and_future_labels_are_preserved() -> anyhow::Result<()> {
    let mut input = market_json();
    input["feeSchedule"]["exponent"] = json!(1.5);
    input["version"] = json!("v3");
    input["comboStatus"] = json!("future-status");
    input["events"][0]["version"] = json!("v3");
    let market: Market = serde_json::from_value(input)?;
    assert_eq!(market.fee_schedule.unwrap().exponent, dec!(1.5));
    assert_eq!(market.version.as_deref(), Some("v3"));
    assert_eq!(market.combo_status.as_deref(), Some("future-status"));
    assert_eq!(market.events.unwrap()[0].version.as_deref(), Some("v3"));
    Ok(())
}

#[test]
fn event_metadata_preserves_open_ended_values_and_optional_objects() -> anyhow::Result<()> {
    let input = market_json();
    let market: Market = serde_json::from_value(input.clone())?;
    assert_eq!(
        serde_json::to_value(market.events.unwrap()[0].event_metadata.as_ref())?,
        input["events"][0]["eventMetadata"]
    );
    for metadata in [json!(null), json!({})] {
        let mut input = market_json();
        input["events"][0]["eventMetadata"] = metadata.clone();
        let market: Market = serde_json::from_value(input)?;
        assert_eq!(
            serde_json::to_value(market.events.unwrap()[0].event_metadata.as_ref())?,
            metadata
        );
    }
    let mut input = market_json();
    input["events"][0]
        .as_object_mut()
        .unwrap()
        .remove("eventMetadata");
    let market: Market = serde_json::from_value(input)?;
    assert!(market.events.unwrap()[0].event_metadata.is_none());
    Ok(())
}

#[cfg(feature = "tracing")]
#[test]
fn metadata_is_not_reported_as_unknown() -> anyhow::Result<()> {
    let mut input = market_json();
    input["events"][0]["$schema"] = json!("https://gamma-api.polymarket.com/schemas/Event.json");
    input["cryptoMarketConfig"]["$schema"] =
        json!("https://gamma-api.polymarket.com/schemas/CryptoMarketConfig.json");
    let mut ignored = Vec::new();
    let _: Option<Market> =
        serde_ignored::deserialize(input, |path| ignored.push(path.to_string()))?;
    assert!(ignored.is_empty(), "unexpected unknown fields: {ignored:?}");
    Ok(())
}

#[test]
fn resolution_values_and_explicit_ineligibility_are_preserved() -> anyhow::Result<()> {
    for mechanism in ["oracle", "derived", "future-route"] {
        for fallback in ["none", "lfmp", "equal_split", "manual", "future-fallback"] {
            let input = json!({"id": "123", "resolutionMechanism": mechanism,
                "fallbackResolutionType": fallback, "tradingEligible": false});
            let market: Market = serde_json::from_value(input)?;
            assert_eq!(market.resolution_mechanism.as_deref(), Some(mechanism));
            assert_eq!(market.fallback_resolution_type.as_deref(), Some(fallback));
            assert_eq!(market.trading_eligible, Some(false));
            assert_eq!(
                serde_json::from_value::<Market>(serde_json::to_value(&market)?)?,
                market
            );
        }
    }
    Ok(())
}
