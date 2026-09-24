//! Reproducible fixtures and the Value-based parser from SDK commit 917c69a.
//! Keep the baseline here rather than checking out or modifying a worktree during benchmarks.
use polymarket_client_sdk_v2 as sdk;
use sdk::{
    clob::ws::{WsMessage, interest::MessageInterest},
    error::Kind,
};
use serde_json::Value;
#[cfg(feature = "tracing")]
use tracing::warn;

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Keep the historical parser signature unchanged for comparison"
)]
pub fn previous_parse_if_interested(
    bytes: &[u8],
    interest: &MessageInterest,
) -> sdk::Result<Vec<WsMessage>> {
    // Parse JSON once into Value
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|err| sdk::error::Error::with_source(Kind::Internal, Box::new(err)))?;

    match &value {
        Value::Object(map) => {
            // Single message: check event_type before full deserialization
            let event_type = map.get("event_type").and_then(Value::as_str);

            match event_type {
                None => Ok(vec![]),
                Some(event_type) if !interest.is_interested_in_event(event_type) => Ok(vec![]),
                Some(_) => {
                    // Interested: deserialize from cached Value (no re-parsing)
                    let msg: WsMessage = serde_json::from_value(value)?;
                    Ok(vec![msg])
                }
            }
        }
        Value::Array(arr) => Ok(arr
            .iter()
            .filter_map(|elem| {
                let obj = elem.as_object()?;
                let event_type = obj.get("event_type").and_then(Value::as_str)?;

                if !interest.is_interested_in_event(event_type) {
                    return None;
                }

                serde_json::from_value(elem.clone())
                    .inspect_err(|err| {
                        #[cfg(feature = "tracing")]
                        warn!(
                            event_type = %event_type,
                            error = %err,
                            "Skipping unknown/invalid WS event in batch"
                        );
                        #[cfg(not(feature = "tracing"))]
                        let _: &serde_json::Error = err;
                    })
                    .ok()
            })
            .collect()),
        _ => Ok(vec![]),
    }
}

/// Synthetic valid snapshot with `levels` bids and asks (not captured production traffic).
#[must_use]
pub fn book_snapshot(levels: usize) -> String {
    use std::fmt::Write as _;
    assert!(
        levels <= 1000,
        "fixture supports up to 1000 levels per side"
    );
    let mut bids = String::new();
    let mut asks = String::new();
    for i in 0..levels {
        if i > 0 {
            bids.push(',');
            asks.push(',');
        }
        write!(
            bids,
            r#"{{"price":"0.{:04}","size":"{}.25"}}"#,
            4999 - i,
            i + 1
        )
        .expect("String write");
        write!(
            asks,
            r#"{{"price":"0.{:04}","size":"{}.75"}}"#,
            5001 + i,
            i + 1
        )
        .expect("String write");
    }
    format!(
        r#"{{"event_type":"book","asset_id":"123456789","market":"0x{}","timestamp":"1790237577978","hash":"book-hash","bids":[{bids}],"asks":[{asks}]}}"#,
        "01".repeat(32)
    )
}
