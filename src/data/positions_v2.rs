//! Wallet-scoped recovery reads. This API version includes both ledgers.
//! Pagination always retains the original anchor and follows opaque cursors.
use std::collections::HashSet;

use super::Client;
use crate::{
    error::Error,
    types::{Address, B256, Decimal, U256},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[non_exhaustive]
pub enum Status {
    Open,
    Redeemable,
    RedeemableLost,
    Mergeable,
    Closed,
}

#[derive(Debug, Deserialize)]
#[non_exhaustive]
pub struct Metadata {
    pub module: String,
    pub module_id: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[non_exhaustive]
pub struct Position {
    pub proxy_wallet: Address,
    pub condition_id: B256,
    #[serde(deserialize_with = "crate::serde_helpers::decimal_id")]
    pub token_id: U256,
    pub status: Status,
    pub outcome: String,
    pub outcome_index: u32,
    pub negative_risk: bool,
    pub redeemable: bool,
    pub mergeable: bool,
    pub metadata: Option<Metadata>,
    pub slug: String,
    #[serde(deserialize_with = "amount")]
    pub current_size: Decimal,
    #[serde(deserialize_with = "amount")]
    pub current_value: Decimal,
    #[serde(deserialize_with = "amount")]
    pub avg_price: Decimal,
    #[serde(deserialize_with = "amount")]
    pub entry_cost_usdc: Decimal,
    #[serde(deserialize_with = "amount")]
    pub total_pnl: Decimal,
    #[serde(deserialize_with = "amount")]
    pub realized_pnl: Decimal,
}

fn amount<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Decimal, D::Error> {
    let raw = <&serde_json::value::RawValue>::deserialize(d)?;
    let s = raw.get();
    let value = s
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(s);
    if value.contains(['e', 'E']) {
        Decimal::from_scientific(value)
    } else {
        Decimal::from_str_exact(value)
    }
    .map_err(serde::de::Error::custom)
}

#[derive(Debug, Deserialize)]
#[non_exhaustive]
pub struct Page {
    pub data: Vec<Position>,
    pub pagination: Pagination,
}
#[derive(Debug, Deserialize)]
#[non_exhaustive]
pub struct Pagination {
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

#[derive(Serialize)]
struct Query<'query> {
    user: Address,
    condition: Option<B256>,
    status: Status,
    cursor: Option<&'query str>,
    limit: u16,
}

impl Client {
    /// Read one page without converting JSON monetary amounts through f64.
    /// CLOSED can return additional wallets. Check the wallet before attributing a row.
    ///
    /// # Errors
    /// Fails on transport, decoding, cursor inconsistencies and invalid anchors.
    pub async fn positions_v2(
        &self,
        user: Address,
        condition: Option<B256>,
        status: Status,
        cursor: Option<&str>,
    ) -> crate::Result<Page> {
        if user.is_zero()
            || condition.is_some_and(|c| c.is_zero())
            || cursor.is_some_and(str::is_empty)
        {
            return Err(Error::validation("invalid position anchor"));
        }
        let response = self
            .client
            .get(self.host.join("v2/positions")?)
            .query(&Query {
                user,
                condition,
                status,
                cursor,
                limit: 500,
            })
            .send()
            .await?
            .error_for_status()?;
        let page: Page = serde_json::from_slice(&response.bytes().await?)?;
        let p = &page.pagination;
        if p.has_more != p.next_cursor.is_some()
            || p.next_cursor
                .as_deref()
                .is_some_and(|c| c.is_empty() || Some(c) == cursor)
        {
            return Err(Error::validation("invalid position cursor"));
        }
        Ok(page)
    }

    /// Fetch a complete single-wallet snapshot. Fail on inconsistent pages.
    ///
    /// # Errors
    /// Reject repeated cursors, duplicate holdings, and out-of-scope or malformed rows.
    pub async fn wallet_positions(
        &self,
        user: Address,
        condition: Option<B256>,
        status: Status,
    ) -> crate::Result<Vec<Position>> {
        let mut cursor = None;
        let mut seen = HashSet::new();
        let mut assets = HashSet::new();
        let mut rows = Vec::new();
        loop {
            let page = self
                .positions_v2(user, condition, status, cursor.as_deref())
                .await?;
            for row in page.data {
                if row.proxy_wallet != user && status == Status::Closed {
                    continue;
                }
                if row.proxy_wallet != user
                    || row.token_id.is_zero()
                    || row.condition_id.is_zero()
                    || condition.is_some_and(|c| c != row.condition_id)
                    || row.current_size < Decimal::ZERO
                    || !assets.insert(row.token_id)
                {
                    return Err(Error::validation("inconsistent wallet positions"));
                }
                rows.push(row);
            }
            let Some(next) = page.pagination.next_cursor else {
                return Ok(rows);
            };
            if !seen.insert(next.clone()) {
                return Err(Error::validation("position cursor cycle"));
            }
            cursor = Some(next);
        }
    }
}
