//! Version-specific asset selection for binary and multi-outcome markets.
use super::response::Market;
use crate::{
    error::Error,
    types::{MarketProtocol, U256},
};

fn parse<E: serde::de::Error>(ids: Vec<String>) -> Result<Vec<U256>, E> {
    ids.into_iter()
        .map(|v| crate::serde_helpers::parse_id(&v))
        .collect()
}

pub(super) mod legacy_ids {
    use super::{U256, parse};
    use serde::{Deserialize as _, Deserializer, Serialize as _, Serializer};
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<U256>>, D::Error> {
        Option::<String>::deserialize(d)?
            .map(|list| parse(serde_json::from_str(&list).map_err(serde::de::Error::custom)?))
            .transpose()
    }
    #[expect(clippy::ref_option, reason = "serde requires this signature")]
    pub fn serialize<S: Serializer>(ids: &Option<Vec<U256>>, s: S) -> Result<S::Ok, S::Error> {
        ids.as_ref()
            .map(|ids| {
                serde_json::to_string(&ids.iter().map(ToString::to_string).collect::<Vec<_>>())
            })
            .transpose()
            .map_err(serde::ser::Error::custom)?
            .serialize(s)
    }
}
pub(super) mod position_ids {
    use super::{U256, parse};
    use serde::{Deserialize as _, Deserializer, Serialize as _, Serializer};
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<U256>>, D::Error> {
        Option::<Vec<String>>::deserialize(d)?
            .map(parse)
            .transpose()
    }
    #[expect(clippy::ref_option, reason = "serde requires this signature")]
    pub fn serialize<S: Serializer>(ids: &Option<Vec<U256>>, s: S) -> Result<S::Ok, S::Error> {
        ids.as_ref()
            .map(|ids| ids.iter().map(ToString::to_string).collect::<Vec<_>>())
            .serialize(s)
    }
}

impl Market {
    /// Select the ledger and outcome-indexed IDs, even when both arrays are populated.
    ///
    /// # Errors
    /// Reject ambiguous outcomes, missing or invalid identifiers, and unknown protocols.
    pub fn trading_assets(&self) -> crate::Result<(MarketProtocol, &[U256])> {
        let protocol = MarketProtocol::parse(self.version.as_deref())?;
        let ids = match protocol {
            MarketProtocol::Ctf => self.clob_token_ids.as_deref(),
            MarketProtocol::Position => self.position_ids.as_deref(),
        }
        .ok_or_else(|| Error::validation("missing protocol-specific assets"))?;
        let labels = self
            .outcomes
            .as_deref()
            .ok_or_else(|| Error::validation("missing outcomes"))?;
        if ids.len() < 2
            || labels.len() != ids.len()
            || ids
                .iter()
                .enumerate()
                .any(|(i, x)| x.is_zero() || ids[..i].contains(x))
            || labels.iter().enumerate().any(|(i, x)| {
                x.trim().is_empty()
                    || labels[..i]
                        .iter()
                        .any(|s| s.trim().eq_ignore_ascii_case(x.trim()))
            })
        {
            return Err(Error::validation("invalid outcome-to-asset mapping"));
        }
        Ok((protocol, ids))
    }

    /// # Errors
    /// Reject unknown protocol versions rather than choosing an arbitrary status field.
    pub fn protocol_resolution_status(&self) -> crate::Result<Option<&str>> {
        Ok(match MarketProtocol::parse(self.version.as_deref())? {
            MarketProtocol::Ctf => self.uma_resolution_status.as_deref(),
            MarketProtocol::Position => self.resolution_status.as_deref(),
        })
    }

    /// # Errors
    /// Reject a version, condition, label or outcome ID mismatch between Gamma and CLOB.
    #[cfg(feature = "clob")]
    pub fn validate_clob(
        &self,
        info: &crate::clob::types::response::ClobMarketInfoResponse,
    ) -> crate::Result<MarketProtocol> {
        let (protocol, ids) = self.trading_assets()?;
        let labels = self.outcomes.as_deref().unwrap_or_default();
        if self.condition_id != Some(info.condition_id)
            || info.condition_id.is_zero()
            || info.version.as_deref() != Some(protocol.as_str())
            || info.tokens.len() != ids.len()
            || !labels.iter().zip(ids).all(|(label, id)| {
                info.tokens.iter().flatten().any(|token| {
                    token.token_id == *id && token.outcome.trim().eq_ignore_ascii_case(label.trim())
                })
            })
        {
            return Err(Error::validation("Gamma and CLOB market identity mismatch"));
        }
        Ok(protocol)
    }
}
