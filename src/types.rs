//! Re-exported types from external crates for convenience.
//!
//! These types are commonly used in this SDK and are re-exported here
//! so users don't need to add these dependencies to their `Cargo.toml`.

/// Ethereum address type and the [`address!`] macro for compile-time address literals.
/// [`ChainId`] is a type alias for `u64` representing EVM chain IDs.
/// [`Signature`] represents cryptographic signatures for signed orders.
/// [`B256`] is a 256-bit fixed-size byte array type used for condition IDs and hashes.
/// [`U256`] is a 256-bit integer
pub use alloy::primitives::{Address, B256, ChainId, Signature, U256, address, b256};
/// Date and time types for timestamps in API responses and order expiration.
pub use chrono::{DateTime, NaiveDate, Utc};
/// Arbitrary precision decimal type for prices, sizes, and amounts.
pub use rust_decimal::Decimal;
/// Macro for creating [`Decimal`] literals at compile time.
///
/// # Example
/// ```
/// use polymarket_client_sdk_v2::types::dec;
/// let price = dec!(0.55);
/// ```
pub use rust_decimal_macros::dec;

/// Market ledger, independent of CLOB server and order payload versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[non_exhaustive]
pub enum MarketProtocol {
    #[serde(rename = "v1")]
    Ctf,
    #[serde(rename = "v2")]
    Position,
}

impl MarketProtocol {
    /// # Errors
    /// Missing or unknown versions cannot select a trading or settlement path.
    pub fn parse(value: Option<&str>) -> crate::Result<Self> {
        match value {
            Some("v1") => Ok(Self::Ctf),
            Some("v2") => Ok(Self::Position),
            _ => Err(crate::error::Error::validation(
                "missing or unsupported market protocol",
            )),
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ctf => "v1",
            Self::Position => "v2",
        }
    }
}
