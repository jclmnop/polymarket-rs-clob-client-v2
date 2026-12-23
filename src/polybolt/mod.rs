//! Authenticated reference prices. Only price data crosses the subscription
//! boundary. Every loss is delivered before the next generation's snapshot.

mod socket;
#[cfg(test)]
mod tests;

use crate::types::Decimal;
use serde::{Deserialize, Serialize};
pub use socket::Client;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Provider {
    Chainlink,
    Binance,
    Pyth,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[non_exhaustive]
pub enum Channel {
    #[serde(rename = "price.crypto")]
    Spot,
    #[serde(rename = "price.crypto.twap")]
    Twap,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    InvalidSubscription,
    Authentication,
    /// The Chainlink key ID was missing or invalid when subscribing.
    ChainlinkKeyRequired,
    /// An explicit chainlink_not_entitled error acknowledgement.
    Entitlement,
    /// The server closed a subscription after rechecking feed access.
    EntitlementRevoked,
    Unavailable,
    SlowConsumer,
    Draining,
    Policy,
    Disconnected,
    Timeout,
    InvalidFrame,
    ProviderMismatch,
    MissingSnapshot,
    Gap,
    Dropped,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ChainlinkKeyRequired => f.write_str("PolyBolt chainlink_key_required"),
            Self::Entitlement => {
                f.write_str("PolyBolt chainlink_not_entitled (subscription denied)")
            }
            Self::EntitlementRevoked => f.write_str("PolyBolt chainlink_not_entitled (close 1008)"),
            _ => write!(f, "PolyBolt {self:?}"),
        }
    }
}
impl std::error::Error for Error {}
impl Error {
    #[must_use]
    pub const fn retryable(self) -> bool {
        !matches!(
            self,
            Self::InvalidSubscription
                | Self::Authentication
                | Self::ChainlinkKeyRequired
                | Self::Entitlement
                | Self::EntitlementRevoked
                | Self::Policy
                | Self::ProviderMismatch
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Subscription {
    channel: Channel,
    filter: Filter,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct Filter {
    symbol: String,
    provider: Provider,
    #[serde(skip_serializing_if = "Option::is_none")]
    window_seconds: Option<u32>,
}

impl Subscription {
    /// Use a pair such as btc/usd or btcusd. None requests spot.
    ///
    /// # Errors
    /// Only Chainlink supports TWAP and only the 60 second window is available.
    pub fn new(pair: &str, provider: Provider, window_seconds: Option<u32>) -> Result<Self, Error> {
        let symbol = pair.replace('/', "").to_ascii_lowercase();
        let channel = match window_seconds {
            None => Channel::Spot,
            Some(60) if provider == Provider::Chainlink => Channel::Twap,
            _ => return Err(Error::InvalidSubscription),
        };
        if symbol.len() < 3
            || symbol.len() > 64
            || !symbol.bytes().all(|b| b.is_ascii_alphanumeric())
            || pair.starts_with('/')
            || pair.ends_with('/')
            || pair.matches('/').count() > 1
        {
            return Err(Error::InvalidSubscription);
        }
        Ok(Self {
            channel,
            filter: Filter {
                symbol,
                provider,
                window_seconds,
            },
        })
    }
}

/// An exact source price and its original Unix millisecond observation time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Point {
    pub timestamp: i64,
    #[serde(deserialize_with = "exact", serialize_with = "serialize_exact")]
    pub full_accuracy_value: Decimal,
}

fn serialize_exact<S: serde::Serializer>(value: &Decimal, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(value)
}

fn exact<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let value = <std::borrow::Cow<'de, str>>::deserialize(d)?;
    Decimal::from_str_exact(&value).map_err(|_| serde::de::Error::custom("invalid price"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Prices {
    Snapshot(Vec<Point>),
    Update(Point),
}

impl Prices {
    #[must_use]
    pub fn points(&self) -> &[Point] {
        match self {
            Self::Snapshot(points) => points,
            Self::Update(point) => std::slice::from_ref(point),
        }
    }
}

/// Sanitized capture representation. Never includes acknowledgements or credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Frame {
    pub generation: u64,
    pub channel: Channel,
    pub seq: u64,
    pub ts: i64,
    pub dropped: u64,
    pub source: Provider,
    pub symbol: String,
    pub window_seconds: Option<u32>,
    pub prices: Prices,
}

#[derive(Deserialize)]
struct Wire<'wire> {
    v: u8,
    channel: Channel,
    seq: u64,
    ts: i64,
    #[serde(default)]
    dropped: u64,
    #[serde(default)]
    snapshot: bool,
    #[serde(borrow)]
    payload: &'wire serde_json::value::RawValue,
}

#[derive(Deserialize)]
struct Header<'wire> {
    symbol: &'wire str,
    source: Provider,
    window_seconds: Option<u32>,
}

#[derive(Deserialize)]
struct Batch {
    data: Vec<Point>,
}

/// One socket per subscription. Check channel-wide sequence before symbol selection.
/// After any error discard this decoder and establish a new authenticated session.
pub struct Decoder {
    subscription: Subscription,
    generation: u64,
    last: Option<u64>,
    seeded: bool,
    failed: bool,
}

impl Decoder {
    #[must_use]
    pub const fn new(subscription: Subscription, generation: u64) -> Self {
        Self {
            subscription,
            generation,
            last: None,
            seeded: false,
            failed: false,
        }
    }

    /// # Errors
    /// Invalid data, an unexpected provider, drops and gaps invalidate this generation.
    pub fn decode(&mut self, bytes: &[u8]) -> Result<Option<Frame>, Error> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        let result = self.parse(bytes);
        self.failed = result.is_err();
        result
    }

    fn parse(&mut self, bytes: &[u8]) -> Result<Option<Frame>, Error> {
        let frame: Wire<'_> =
            serde_json::from_slice(bytes).map_err(|_redacted| Error::InvalidFrame)?;
        if frame.v != 1 || frame.channel != self.subscription.channel || frame.ts <= 0 {
            return Err(Error::InvalidFrame);
        }
        if frame.dropped != 0 {
            return Err(Error::Dropped);
        }
        if self
            .last
            .is_some_and(|n| n.checked_add(1) != Some(frame.seq))
        {
            return Err(Error::Gap);
        }
        self.last = Some(frame.seq);
        let payload = frame.payload.get();
        let header: Header<'_> =
            serde_json::from_str(payload).map_err(|_redacted| Error::InvalidFrame)?;
        let filter = &self.subscription.filter;
        if header.symbol != filter.symbol {
            return Ok(None);
        }
        if header.source != filter.provider || header.window_seconds != filter.window_seconds {
            return Err(Error::ProviderMismatch);
        }
        let prices = if frame.snapshot {
            let batch: Batch =
                serde_json::from_str(payload).map_err(|_redacted| Error::InvalidFrame)?;
            if self.seeded {
                return Err(Error::InvalidFrame);
            }
            self.seeded = true;
            Prices::Snapshot(batch.data)
        } else {
            if !self.seeded {
                return Err(Error::MissingSnapshot);
            }
            Prices::Update(serde_json::from_str(payload).map_err(|_redacted| Error::InvalidFrame)?)
        };
        if prices
            .points()
            .iter()
            .any(|point| point.timestamp <= 0 || point.full_accuracy_value <= Decimal::ZERO)
        {
            return Err(Error::InvalidFrame);
        }
        Ok(Some(Frame {
            generation: self.generation,
            channel: frame.channel,
            seq: frame.seq,
            ts: frame.ts,
            dropped: frame.dropped,
            source: header.source,
            symbol: header.symbol.to_owned(),
            window_seconds: header.window_seconds,
            prices,
        }))
    }
}
