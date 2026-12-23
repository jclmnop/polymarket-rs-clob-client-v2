#![cfg(all(feature = "clob", feature = "ws"))]
use futures::{SinkExt as _, StreamExt as _};
use polymarket_client_sdk_v2::{
    clob::ws::{Client, WsMessage},
    types::U256,
    ws::config::Config,
};
use serde_json::json;
use std::time::Duration;
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};

#[tokio::test]
async fn selective_streams_share_parser_interests_without_broadening_each_other()
-> anyhow::Result<()> {
    use polymarket_client_sdk_v2::clob::ws::interest::MessageInterest;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (start, ready) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await?;
        let mut ws = accept_async(socket).await?;
        ws.next()
            .await
            .ok_or_else(|| anyhow::anyhow!("missing request"))??;
        ready.await?;
        let market = format!("0x{}", "01".repeat(32));
        ws.send(Message::Text(json!([
            {"event_type":"book", "asset_id":"2", "market":market, "timestamp":"1000", "bids":[], "asks":[]},
            {"event_type":"book", "asset_id":"1", "market":market, "timestamp":"1000", "bids":[], "asks":[]},
            {"event_type":"price_change", "market":market, "timestamp":"1000", "price_changes":[{"asset_id":"1", "price":"0.5", "size":"2", "side":"BUY"}]}
        ]).to_string().into())).await?;
        while let Some(message) = ws.next().await {
            if matches!(message?, Message::Close(_)) {
                break;
            }
        }
        anyhow::Ok(())
    });
    let client = Client::new(&format!("ws://{address}"), Config::default())?;
    assert!(
        client
            .subscribe_market_events(vec![U256::from(1)], false, Some(MessageInterest::USER))
            .is_err()
    );
    let mut books = Box::pin(client.subscribe_market_events(
        vec![U256::from(1)],
        false,
        Some(MessageInterest::BOOK),
    )?);
    let clone = client.clone();
    let mut prices = Box::pin(clone.subscribe_market_events(
        vec![U256::from(1)],
        false,
        Some(MessageInterest::PRICE_CHANGE | MessageInterest::USER),
    )?);
    start
        .send(())
        .map_err(|()| anyhow::anyhow!("server ended"))?;
    let book = timeout(Duration::from_secs(3), books.next())
        .await?
        .ok_or_else(|| anyhow::anyhow!("book stream ended"))??;
    assert!(matches!(book, WsMessage::Book(v) if v.asset_id == U256::from(1)));
    let price = timeout(Duration::from_secs(3), prices.next())
        .await?
        .ok_or_else(|| anyhow::anyhow!("price stream ended"))??;
    assert!(matches!(price, WsMessage::PriceChange(_)));
    client.shutdown().await?;
    assert!(books.next().await.is_none());
    assert!(prices.next().await.is_none());
    timeout(Duration::from_secs(3), server).await???;
    Ok(())
}

#[tokio::test]
async fn mixed_market_messages_preserve_dispatch_order_on_one_subscription() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await?;
        let mut ws = accept_async(socket).await?;
        let request = ws
            .next()
            .await
            .ok_or_else(|| anyhow::anyhow!("subscription missing"))??;
        let request: serde_json::Value = serde_json::from_str(request.to_text()?)?;
        assert_eq!(request["custom_feature_enabled"], true);
        let market = format!("0x{}", "01".repeat(32));
        ws.send(Message::Text(json!([
            {"event_type":"book", "asset_id":"1", "market":market, "timestamp":"1000", "bids":[], "asks":[]},
            {"event_type":"price_change", "market":market, "timestamp":"1000", "price_changes":[{"asset_id":"1", "price":"0.5", "size":"2", "side":"BUY"}]},
            {"event_type":"best_bid_ask", "asset_id":"1", "market":market, "timestamp":"1000", "best_bid":"0.5", "best_ask":"0.6", "spread":"0.1"}
        ]).to_string().into())).await?;
        while let Some(message) = ws.next().await {
            match message? {
                Message::Close(_) => break,
                Message::Text(text) if text == "PING" => {
                    ws.send(Message::Text("PONG".into())).await?;
                }
                Message::Text(text) => anyhow::bail!("unexpected extra subscription: {text}"),
                _ => {}
            }
        }
        anyhow::Ok(())
    });
    let client = Client::new(&format!("ws://{address}"), Config::default())?;
    let mut stream = Box::pin(client.subscribe_market_events(vec![U256::from(1)], true, None)?);
    let messages = timeout(Duration::from_secs(3), async {
        let mut messages = Vec::new();
        for _ in 0..3 {
            messages.push(
                stream
                    .next()
                    .await
                    .ok_or_else(|| anyhow::anyhow!("stream ended"))??,
            );
        }
        anyhow::Ok(messages)
    })
    .await??;
    assert!(matches!(
        messages.as_slice(),
        [
            WsMessage::Book(_),
            WsMessage::PriceChange(_),
            WsMessage::BestBidAsk(_)
        ]
    ));
    client.shutdown().await?;
    timeout(Duration::from_secs(3), server).await???;
    Ok(())
}

#[tokio::test]
async fn lagged_subscription_errors_and_ends_instead_of_continuing_with_missing_data()
-> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (start, ready) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await?;
        let mut ws = accept_async(socket).await?;
        ws.next()
            .await
            .ok_or_else(|| anyhow::anyhow!("missing subscription"))??;
        ready.await?;
        let market = format!("0x{}", "01".repeat(32));
        for n in 0..2048 {
            ws.send(Message::Text(json!({"event_type":"book","asset_id":"1","market":market,"timestamp":(1000+n).to_string(),"bids":[],"asks":[]}).to_string().into())).await?;
            if n % 16 == 0 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        while let Some(message) = ws.next().await {
            if matches!(message?, Message::Close(_)) {
                break;
            }
        }
        anyhow::Ok(())
    });
    let client = Client::new(&format!("ws://{address}"), Config::default())?;
    let mut slow = Box::pin(client.subscribe_market_events(vec![U256::from(1)], false, None)?);
    let mut fast = Box::pin(client.subscribe_market_events(vec![U256::from(1)], false, None)?);
    start
        .send(())
        .map_err(|()| anyhow::anyhow!("server ended"))?;
    timeout(Duration::from_secs(10), async {
        for _ in 0..2048 {
            fast.next()
                .await
                .ok_or_else(|| anyhow::anyhow!("fast stream ended"))??;
        }
        anyhow::Ok(())
    })
    .await??;
    let error = slow
        .next()
        .await
        .ok_or_else(|| anyhow::anyhow!("slow stream ended without loss error"))?
        .expect_err("a lagged stream must not yield a later book as healthy");
    assert!(error.to_string().contains("lost"), "{error}");
    assert!(slow.next().await.is_none());
    client.shutdown().await?;
    timeout(Duration::from_secs(3), server).await???;
    Ok(())
}

#[tokio::test]
async fn session_ends_on_transport_loss_or_malformed_interested_batch() -> anyhow::Result<()> {
    for malformed in [true, false] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (go, ready) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let mut ws = accept_async(socket).await?;
            ws.next().await.unwrap()?;
            let good = json!({"event_type":"book","market":format!("0x{}", "01".repeat(32)),"asset_id":"1","timestamp":"1111","asks":[],"bids":[]});
            ws.send(Message::Text(good.to_string().into())).await?;
            ready.await?;
            if malformed {
                ws.send(Message::Text(
                    json!([good,{"event_type":"book","seq":"bad"}])
                        .to_string()
                        .into(),
                ))
                .await?;
                let _ = ws.next().await;
            } else {
                ws.close(None).await?;
            }
            anyhow::Ok(())
        });
        let client = Client::new(&format!("ws://{address}"), Config::default())?;
        let mut stream =
            Box::pin(client.subscribe_market_session(vec![U256::from(1)], false, None)?);
        let limit = Duration::from_secs(3);
        assert!(matches!(
            timeout(limit, stream.next()).await?,
            Some(Ok(WsMessage::Book(_)))
        ));
        go.send(()).unwrap();
        assert!(matches!(timeout(limit, stream.next()).await?, Some(Err(_))));
        assert!(stream.next().await.is_none());
        drop(client);
        timeout(limit, server).await???;
    }
    Ok(())
}
