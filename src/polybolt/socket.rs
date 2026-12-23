use std::time::Duration;

use super::{Channel, Decoder, Error, Frame, Provider, Subscription};
use crate::auth::Credentials;
use futures::{SinkExt as _, Stream, StreamExt as _};
use secrecy::{ExposeSecret as _, SecretString};
use serde::{Deserialize, Serialize};
use tokio::{
    io::AsyncWriteExt as _,
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{
        Message, Utf8Bytes,
        protocol::frame::{
            FrameHeader,
            coding::{Data, OpCode},
        },
    },
};
use tracing::instrument::WithSubscriber as _;
use zeroize::Zeroizing;

const ENDPOINT: &str = "wss://ws-live-v2.polymarket.com/ws";
const HANDSHAKE: Duration = Duration::from_secs(15);
const SILENCE: Duration = Duration::from_secs(45);
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Credentials are never part of a URL, an error or a price event. Production
/// connections always use TLS to the fixed Polymarket endpoint.
#[derive(Clone)]
pub struct Client {
    #[cfg(feature = "polybolt-test")]
    fixture: Option<std::net::SocketAddr>,
    clob: Credentials,
    username: Option<SecretString>,
}

#[derive(Serialize)]
struct Request<'wire> {
    op: &'static str,
    rid: &'static str,
    auth: Keys<'wire>,
    #[serde(skip_serializing_if = "Option::is_none")]
    chainlink_api_key: Option<&'wire str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Keys<'wire> {
    api_key: uuid::Uuid,
    secret: &'wire str,
    passphrase: &'wire str,
}

#[derive(Deserialize)]
struct Ack<'wire> {
    op: Option<&'wire str>,
    code: Option<&'wire str>,
    rid: Option<&'wire str>,
    channel: Option<Channel>,
    provider: Option<Provider>,
}

impl<'wire> Ack<'wire> {
    fn parse(bytes: &'wire [u8]) -> Result<Self, Error> {
        let msg: Self = serde_json::from_slice(bytes).map_err(|_redacted| Error::InvalidFrame)?;
        if msg.op == Some("error") {
            return Err(match msg.code {
                Some("auth_required" | "auth_expired" | "auth_invalid" | "auth_attempts") => {
                    Error::Authentication
                }
                Some("chainlink_key_required") => Error::ChainlinkKeyRequired,
                Some("auth_unavailable") => Error::Unavailable,
                Some("chainlink_not_entitled") => Error::Entitlement,
                Some("provider_required" | "bad_filter" | "bad_channel") => {
                    Error::InvalidSubscription
                }
                _ => Error::Policy,
            });
        }
        Ok(msg)
    }
}

fn close(code: u16, reason: &str) -> Error {
    match code {
        4001 => Error::Authentication,
        4002 => Error::SlowConsumer,
        4003 => Error::Draining,
        // 1008 is a general policy violation. Never echo arbitrary close text.
        1008 if reason == "chainlink_not_entitled" => Error::EntitlementRevoked,
        1008 | 4008 => Error::Policy,
        _ => Error::Disconnected,
    }
}

async fn text(socket: &mut Socket) -> Result<Utf8Bytes, Error> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(bytes))) => return Ok(bytes),
            Some(Ok(Message::Ping(_))) => socket
                .flush()
                .await
                .map_err(|_redacted| Error::Disconnected)?,
            Some(Ok(Message::Pong(_))) => (),
            Some(Ok(Message::Close(Some(info)))) => {
                return Err(close(info.code.into(), &info.reason));
            }
            Some(Ok(Message::Binary(_) | Message::Frame(_))) => return Err(Error::InvalidFrame),
            _ => return Err(Error::Disconnected),
        }
    }
}

impl Client {
    #[must_use]
    pub const fn new(clob: Credentials, username: Option<SecretString>) -> Self {
        Self {
            clob,
            username,
            #[cfg(feature = "polybolt-test")]
            fixture: None,
        }
    }

    /// Loopback test transport. Can only send built-in synthetic keys.
    ///
    /// # Errors
    /// Reject every non-loopback address.
    #[cfg(feature = "polybolt-test")]
    pub fn fixture(addr: std::net::SocketAddr) -> Result<Self, Error> {
        if !addr.ip().is_loopback() {
            return Err(Error::Policy);
        }
        Ok(Self {
            clob: Credentials::new(
                uuid::Uuid::from_u128(1),
                "mock-secret".into(),
                "mock-pass".into(),
            ),
            username: Some(SecretString::from("mock-user")),
            fixture: Some(addr),
        })
    }

    // tungstenite's protocol logger can format whole unmasked outbound frames.
    // Encode only the very first, final text frame directly on the negotiated
    // socket. No extension or prior writes are pending. Wipe both buffers.
    async fn authenticate(&self, socket: &mut Socket, provider: Provider) -> Result<(), Error> {
        let auth = Request {
            op: "auth",
            rid: "a1",
            auth: Keys {
                api_key: self.clob.key(),
                secret: self.clob.secret().expose_secret(),
                passphrase: self.clob.passphrase().expose_secret(),
            },
            chainlink_api_key: if provider == Provider::Chainlink {
                Some(
                    self.username
                        .as_ref()
                        .ok_or(Error::Authentication)?
                        .expose_secret(),
                )
            } else {
                None
            },
        };
        let mut data = Zeroizing::new(Vec::with_capacity(1024));
        serde_json::to_writer(&mut *data, &auth).map_err(|_redacted| Error::Authentication)?;
        if data.len() > 65535 {
            return Err(Error::Authentication);
        }
        let mask = rand::random::<[u8; 4]>();
        let mut raw = Zeroizing::new(Vec::with_capacity(data.len() + 14));
        FrameHeader {
            opcode: OpCode::Data(Data::Text),
            mask: Some(mask),
            ..FrameHeader::default()
        }
        .format(data.len() as u64, &mut *raw)
        .map_err(|_redacted| Error::Authentication)?;
        raw.extend(data.iter().enumerate().map(|(i, b)| *b ^ mask[i % 4]));
        socket
            .get_mut()
            .write_all(&raw)
            .await
            .map_err(|_redacted| Error::Disconnected)?;
        socket
            .get_mut()
            .flush()
            .await
            .map_err(|_redacted| Error::Disconnected)
    }

    async fn open(&self, url: &str, subscription: &Subscription) -> Result<Socket, Error> {
        if self.clob.key().is_nil()
            || self.clob.secret().expose_secret().trim().is_empty()
            || self.clob.passphrase().expose_secret().trim().is_empty()
            || (subscription.filter.provider == Provider::Chainlink
                && self
                    .username
                    .as_ref()
                    .is_none_or(|k| k.expose_secret().trim().is_empty()))
        {
            return Err(Error::Authentication);
        }
        let (mut socket, _) = connect_async(url)
            .await
            .map_err(|_redacted| Error::Disconnected)?;
        self.authenticate(&mut socket, subscription.filter.provider)
            .await?;
        let response = text(&mut socket).await?;
        let ack = Ack::parse(response.as_bytes())?;
        if ack.op != Some("authed") || ack.rid != Some("a1") {
            return Err(Error::Authentication);
        }
        let request =
            serde_json::json!({"op":"subscribe","rid":"s1","subscriptions":[subscription]});
        socket
            .send(Message::Text(request.to_string().into()))
            .await
            .map_err(|_redacted| Error::Disconnected)?;
        let response = text(&mut socket).await?;
        let ack = Ack::parse(response.as_bytes())?;
        if ack.op != Some("subscribed")
            || ack.rid != Some("s1")
            || ack.channel != Some(subscription.channel)
        {
            return Err(Error::InvalidSubscription);
        }
        if ack
            .provider
            .is_some_and(|p| p != subscription.filter.provider)
        {
            return Err(Error::ProviderMismatch);
        }
        Ok(socket)
    }

    /// A separate stream per symbol/channel. Every error invalidates any previous
    /// snapshot. Terminal refusals end the stream. Transient losses reconnect with
    /// jitter and a new generation. Drop the stream to cancel reconnection.
    pub fn prices(
        &self,
        subscription: Subscription,
    ) -> impl Stream<Item = Result<Frame, Error>> + Send + 'static {
        #[cfg(feature = "polybolt-test")]
        if let Some(addr) = self.fixture {
            return self.run(format!("ws://{addr}"), subscription);
        }
        self.run(ENDPOINT.to_owned(), subscription)
    }

    fn run(
        &self,
        url: String,
        subscription: Subscription,
    ) -> impl Stream<Item = Result<Frame, Error>> + Send + 'static {
        let client = self.clone();
        async_stream::stream! {
            let mut attempt=0_u32;
            let mut drained=false;
            let quiet=tracing::Dispatch::none();
            for generation in 1_u64.. {
                let connected=timeout(HANDSHAKE,client.open(&url,&subscription).with_subscriber(quiet.clone())).await.unwrap_or(Err(Error::Timeout));
                let loss=match connected {
                    Err(e)=>e,
                    Ok(mut socket)=>{
                        let mut decoder=Decoder::new(subscription.clone(),generation);
                        loop {
                            let frame=timeout(SILENCE,text(&mut socket).with_subscriber(quiet.clone())).await.unwrap_or(Err(Error::Timeout));
                            match frame.and_then(|bytes|{
                                let msg=Ack::parse(bytes.as_bytes())?;
                                match msg.op{
                                    Some("pong")=>Ok(None),
                                    None=>decoder.decode(bytes.as_bytes()),
                                    _=>Err(Error::InvalidFrame),
                                }
                            }){
                                Ok(Some(data))=>{attempt=0;drained=false;yield Ok(data);}
                                Ok(None)=>(),
                                Err(error)=>break error,
                            }
                        }
                    }
                };
                yield Err(loss);
                if !loss.retryable() || (drained && loss==Error::Draining){break}
                let millis=if loss==Error::Draining{
                    drained=true;
                    rand::random_range(0..=10_000_u64)
                }else{
                    let base=(250_u64<<attempt.min(6)).min(15_000);
                    attempt=attempt.saturating_add(1);
                    rand::random_range(base..=base*2)
                };
                sleep(Duration::from_millis(millis)).await;
            }
        }
    }
    #[cfg(test)]
    pub(super) fn test_prices(
        &self,
        url: String,
        subscription: Subscription,
    ) -> impl Stream<Item = Result<Frame, Error>> + Send + 'static {
        self.run(url, subscription)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn close_and_refusal_policy() {
        for (code, reason, retry) in [
            (4001, Error::Authentication, false),
            (4002, Error::SlowConsumer, true),
            (4003, Error::Draining, true),
            (4008, Error::Policy, false),
            (1008, Error::Policy, false),
        ] {
            assert_eq!(close(code, "ignored"), reason);
            assert_eq!(reason.retryable(), retry);
        }
        let revoked = close(1008, "chainlink_not_entitled");
        assert_eq!(revoked, Error::EntitlementRevoked);
        assert!(!revoked.retryable());
        assert!(revoked.to_string().contains("close 1008"));
        assert!(
            !close(1008, "private reason")
                .to_string()
                .contains("private")
        );
        for (code, reason) in [
            ("auth_invalid", Error::Authentication),
            ("auth_unavailable", Error::Unavailable),
            ("chainlink_key_required", Error::ChainlinkKeyRequired),
            ("chainlink_not_entitled", Error::Entitlement),
            ("bad_filter", Error::InvalidSubscription),
        ] {
            let raw = serde_json::json!({"op":"error","code":code,"message":"ignored"}).to_string();
            assert_eq!(Ack::parse(raw.as_bytes()).err(), Some(reason));
            if code.starts_with("chainlink_") {
                assert!(!reason.retryable());
                assert!(reason.to_string().contains(code));
                assert!(!reason.to_string().contains("ignored"));
            }
        }
    }
}
