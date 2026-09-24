#![cfg(all(feature = "clob", feature = "ws"))]
use polymarket_client_sdk_v2::clob::ws::{
    WsMessage, interest::MessageInterest, types::response::parse_if_interested,
};
use serde_json::{Value, json};

fn fixtures() -> Vec<Value> {
    let market = format!("0x{}", "01".repeat(32));
    let common = json!({"market": market, "asset_id":"1", "timestamp":"1790237577978"});
    [
        json!({"event_type":"book", "bids":[{"price":"0.49", "size":"12.25"}], "asks":[{"price":"0.51","size":"3"}], "hash":"h"}),
        json!({"event_type":"price_change","price_changes":[{"asset_id":"1","price":"0.5","size":"10","side":"BUY","hash":"h","best_bid":"0.5","best_ask":"0.6"}]}),
        json!({"event_type":"tick_size_change","old_tick_size":"0.01","new_tick_size":"0.001"}),
        json!({"event_type":"last_trade_price","price":"0.5","side":"BUY","size":"20","fee_rate_bps":"0"}),
        json!({"event_type":"best_bid_ask","best_bid":"0.49","best_ask":"0.51","spread":"0.02"}),
        json!({"event_type":"new_market","id":"m","question":"q","slug":"s","description":"d","asset_ids":["1","2"],"outcomes":["Yes","No"],"event_message":{"id":"e","ticker":"t","slug":"s","title":"title","description":"d"}}),
        json!({"event_type":"market_resolved","id":"m","assets_ids":["1","2"],"winning_asset_id":"1","winning_outcome":"Yes","outcomes":null}),
        json!({"event_type":"trade","id":"t","side":"BUY","size":"2","price":"0.5","status":"RETRYING","type":"TRADE","transaction_hash":"","match_time":"1790237577000","maker_orders":[]}),
        json!({"event_type":"order","id":"o","side":"SELL","price":"0.5","type":"UPDATE","original_size":"20","size_matched":"3","associate_trades":["t"],"status":"LIVE"}),
    ].into_iter().map(|mut payload| {
        payload.as_object_mut().expect("fixture object").extend(common.as_object().expect("common object").clone());
        payload
    }).collect()
}

#[test]
fn direct_dispatch_preserves_all_nine_variants_and_payload_fields() -> anyhow::Result<()> {
    let fixtures = fixtures();
    for fixture in &fixtures {
        let bytes = serde_json::to_vec(fixture)?;
        let interest =
            MessageInterest::from_event_type(fixture["event_type"].as_str().expect("tag"));
        let expected: WsMessage = serde_json::from_slice(&bytes)?;
        let parsed = parse_if_interested(&bytes, &interest)?;
        assert_eq!(parsed.len(), 1);
        assert_eq!(format!("{:?}", parsed[0]), format!("{expected:?}"));
        assert!(
            parse_if_interested(&bytes, &MessageInterest::ALL.difference(interest))?.is_empty()
        );
    }
    let batch = parse_if_interested(&serde_json::to_vec(&fixtures)?, &MessageInterest::ALL)?;
    assert_eq!(batch.len(), fixtures.len());
    for (got, fixture) in batch.iter().zip(fixtures) {
        let expected: WsMessage = serde_json::from_value(fixture)?;
        assert_eq!(format!("{got:?}"), format!("{expected:?}"));
    }
    Ok(())
}

#[test]
fn discriminator_position_and_json_escapes_are_supported() -> anyhow::Result<()> {
    let fields = r#""asset_id":"1","market":"0x0101010101010101010101010101010101010101010101010101010101010101","timestamp":"1000","bids":[],"asks":[]"#;
    for object in [
        format!(r#"{{"event_type":"book",{fields}}}"#),
        format!(r#"{{{fields},"event_type":"book"}}"#),
        format!(r#"{{{fields},"event\u005ftype":"bo\u006fk"}}"#),
    ] {
        for frame in [format!(" \r\n\t{object} "), format!("[{object}]")] {
            let parsed = parse_if_interested(frame.as_bytes(), &MessageInterest::BOOK)?;
            assert!(matches!(parsed.as_slice(), [WsMessage::Book(_)]));
        }
    }
    Ok(())
}

#[test]
fn malformed_payloads_keep_single_error_and_batch_skip_semantics() -> anyhow::Result<()> {
    let invalid = r#"{"event_type":"book","asset_id":"not-a-token"}"#;
    parse_if_interested(invalid.as_bytes(), &MessageInterest::BOOK).expect_err("single must fail");
    assert!(parse_if_interested(invalid.as_bytes(), &MessageInterest::PRICE_CHANGE)?.is_empty());
    let valid = fixtures().remove(1).to_string();
    let batch = format!(
        r#"[null,42,true,"book",[],{{}},{{"event_type":null}},{{"event_type":42}},{{"event_type":[]}},{{"event_type":{{}}}},{{"event_type":"future"}},{invalid},{valid},{invalid},{valid}]"#
    );
    let parsed = parse_if_interested(batch.as_bytes(), &MessageInterest::ALL)?;
    assert_eq!(parsed.len(), 2);
    assert!(
        parsed
            .iter()
            .all(|event| matches!(event, WsMessage::PriceChange(_)))
    );
    for value in ["null", "42", "[]", "{}"] {
        assert!(
            parse_if_interested(
                format!(r#"{{"event_type":{value}}}"#).as_bytes(),
                &MessageInterest::ALL
            )?
            .is_empty()
        );
    }
    Ok(())
}

#[test]
fn malformed_json_is_not_hidden_by_empty_interest_or_batch_tolerance() {
    for frame in [
        "",
        " ",
        "{",
        "[",
        r#"{"event_type":"book","bids":[}"#,
        r#"[{"event_type":"book"},]"#,
        r#"{"event_type":"future"} garbage"#,
        r#"[{"event_type":"future"}] null"#,
        r#"[{"event_type":"book"},{"bad":trux}]"#,
    ] {
        for interest in [MessageInterest::NONE, MessageInterest::ALL] {
            parse_if_interested(frame.as_bytes(), &interest).expect_err("invalid JSON must fail");
        }
    }
}

#[test]
fn direct_struct_dispatch_rejects_duplicate_fields() {
    // Value trees used to silently collapse duplicate fields. Direct struct decoding rejects
    // ambiguous payloads instead; within a batch these still follow the skip-invalid policy.
    let invalid = r#"{"event_type":"book","asset_id":"1","asset_id":"2","market":"0x0101010101010101010101010101010101010101010101010101010101010101","timestamp":"1000"}"#;
    parse_if_interested(invalid.as_bytes(), &MessageInterest::BOOK).expect_err("duplicate asset");
    assert!(
        parse_if_interested(format!("[{invalid}]").as_bytes(), &MessageInterest::BOOK)
            .expect("valid frame")
            .is_empty()
    );
}
