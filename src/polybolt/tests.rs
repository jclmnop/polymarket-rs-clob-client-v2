use super::*;
use crate::auth::{Credentials, SecretString};
use futures::{SinkExt as _, StreamExt as _};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tracing::instrument::WithSubscriber as _;
use uuid::Uuid;

fn spec() -> Subscription {
    Subscription::new("btc/usd", Provider::Chainlink, Some(60)).unwrap()
}
fn data(seq: u64, snapshot: bool) -> Value {
    let price = json!({"timestamp":1_788_886_057_000_i64,"value":78_788.525_642_908_79,"full_accuracy_value":"78788.525642908795142144"});
    let mut payload = json!({"source":"chainlink","symbol":"btcusd","window_seconds":60});
    if snapshot {
        payload["data"] = json!([price, price]);
    } else {
        payload
            .as_object_mut()
            .unwrap()
            .extend(price.as_object().unwrap().clone());
    }
    json!({"v":1,"channel":"price.crypto.twap","seq":seq,"ts":1_788_886_175_000_i64,"snapshot":snapshot,"payload":payload})
}

#[test]
fn validates_exact_points_snapshots_and_provider() {
    assert_eq!(
        Subscription::new("btc/usd", Provider::Chainlink, Some(30)),
        Err(Error::InvalidSubscription)
    );
    assert!(Subscription::new("btcusd", Provider::Binance, Some(60)).is_err());
    let mut decoder = Decoder::new(spec(), 8);
    let initial = decoder
        .decode(data(2, true).to_string().as_bytes())
        .unwrap()
        .unwrap();
    assert_eq!(initial.prices.points().len(), 2);
    assert_eq!(
        initial.prices.points()[0].full_accuracy_value.to_string(),
        "78788.525642908795142144"
    );
    let mut other = data(3, false);
    other["payload"]["symbol"] = json!("ethusd");
    assert!(
        decoder
            .decode(other.to_string().as_bytes())
            .unwrap()
            .is_none()
    );
    let next = decoder
        .decode(data(4, false).to_string().as_bytes())
        .unwrap()
        .unwrap();
    assert!(matches!(next.prices, Prices::Update(_)));
    assert_eq!(
        decoder.decode(data(6, false).to_string().as_bytes()),
        Err(Error::Gap)
    );
    assert_eq!(
        decoder.decode(data(5, false).to_string().as_bytes()),
        Err(Error::Disconnected)
    );
    let mut batch = data(2, true);
    batch["payload"]["data"] = json!([]);
    assert!(
        Decoder::new(spec(), 9)
            .decode(batch.to_string().as_bytes())
            .unwrap()
            .unwrap()
            .prices
            .points()
            .is_empty()
    );
    for (field, v) in [("source", json!("pyth")), ("window_seconds", json!(30))] {
        let mut f = data(2, true);
        f["payload"][field] = v;
        assert_eq!(
            Decoder::new(spec(), 1).decode(f.to_string().as_bytes()),
            Err(Error::ProviderMismatch)
        );
    }
    let mut f = data(3, false);
    assert_eq!(
        Decoder::new(spec(), 1).decode(f.to_string().as_bytes()),
        Err(Error::MissingSnapshot)
    );
    f["dropped"] = json!(1);
    assert_eq!(
        Decoder::new(spec(), 1).decode(f.to_string().as_bytes()),
        Err(Error::Dropped)
    );
    let mut f = data(1, true);
    f["channel"] = json!("price.crypto");
    f["payload"]
        .as_object_mut()
        .unwrap()
        .remove("window_seconds");
    f["payload"]["source"] = json!("binance");
    let spot = Subscription::new("btcusd", Provider::Binance, None).unwrap();
    assert!(
        Decoder::new(spot, 1)
            .decode(f.to_string().as_bytes())
            .unwrap()
            .is_some()
    );
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

const SECRET: &str = "synthetic-only-secret";
const PASS: &str = "synthetic-only-pass";
const USER: &str = "synthetic-only-streams";
fn client() -> Client {
    Client::new(
        Credentials::new(Uuid::from_u128(144), SECRET.into(), PASS.into()),
        Some(SecretString::from(USER)),
    )
}

#[tokio::test]
async fn authenticates_before_subscribing_pongs_reseeds_and_redacts() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        for round in 0..2 {
            let (socket, _) = listener.accept().await?;
            let mut ws = accept_async(socket).await?;
            let auth: Value = serde_json::from_slice(&ws.next().await.unwrap()?.into_data())?;
            assert_eq!(auth["op"], "auth");
            assert_eq!(auth["chainlink_api_key"], USER);
            assert_eq!(auth["auth"]["secret"], SECRET);
            assert_eq!(auth["auth"]["passphrase"], PASS);
            assert!(timeout(Duration::from_millis(20), ws.next()).await.is_err());
            ws.send(Message::Ping(vec![87].into())).await?;
            assert!(matches!(ws.next().await.unwrap()?, Message::Pong(_)));
            ws.send(Message::text(
                json!({"op":"authed","rid":auth["rid"]}).to_string(),
            ))
            .await?;
            let req: Value = serde_json::from_slice(&ws.next().await.unwrap()?.into_data())?;
            assert_eq!(req["op"], "subscribe");
            assert_eq!(
                req["subscriptions"][0],
                json!({"channel":"price.crypto.twap","filter":{"provider":"chainlink","symbol":"btcusd","window_seconds":60}})
            );
            ws.send(Message::text(json!({"op":"subscribed","rid":req["rid"],"channel":"price.crypto.twap","provider":"chainlink"}).to_string())).await?;
            ws.send(Message::text(data(1, true).to_string())).await?;
            let last = if round == 0 {
                data(3, false)
            } else {
                json!({"op":"error","code":"chainlink_not_entitled","message":SECRET})
            };
            ws.send(Message::text(last.to_string())).await?;
        }
        anyhow::Ok(())
    });
    let logs = Logs::default();
    let sink = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || sink.clone())
        .finish();
    let mut stream = Box::pin(client().test_prices(format!("ws://{addr}"), spec()));
    let result = async {
        tracing::info!("capturing");
        for (generation, expected) in [(1, Error::Gap), (2, Error::Entitlement)] {
            assert_eq!(stream.next().await.unwrap().unwrap().generation, generation);
            let loss = stream.next().await.unwrap().unwrap_err();
            assert_eq!(loss, expected);
            tracing::error!(?loss, "{loss}");
        }
        assert!(stream.next().await.is_none());
    };

    timeout(Duration::from_secs(5), result.with_subscriber(subscriber)).await?;
    server.await??;
    let output = String::from_utf8(logs.0.lock().unwrap().clone())?;
    assert!(output.contains("capturing"));
    for marker in [SECRET, PASS, USER, "00000000-0000-0000-0000-000000000090"] {
        assert!(!output.contains(marker));
    }
    Ok(())
}
