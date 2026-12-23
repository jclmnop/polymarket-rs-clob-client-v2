//! Market-channel continuity, shared by live consumers and capture replay.
//! Attach one instance to one market and transport generation. A new session must
//! build fresh depth. A successful snapshot always replaces, never merges, depth.

use super::{BookUpdate, PriceChange, PriceChangeBatchEntry};
use crate::clob::types::Side;
use crate::types::{B256, Decimal, U256};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use uuid::Uuid;

/// Unverified means a full snapshot without a cursor. The first numbered
/// update establishes the baseline, without proving the intervening interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum State {
    Missing,
    Unverified,
    Verified { epoch: Uuid, seq: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Loss {
    OldGeneration,
    WrongSubscription,
    MissingSnapshot,
    Malformed,
    EpochChanged,
    Gap { last: u64, received: u64 },
    Conflict,
    UnverifiableDuplicate,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Level {
    seq: u64,
    price: Decimal,
    size: Decimal,
    side: Side,
}

const HISTORY: usize = 32;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Asset {
    id: U256,
    state: State,
    snapshot: Option<u64>,
    recent: VecDeque<Level>,
}

impl Asset {
    fn apply(&mut self, entry: &PriceChangeBatchEntry) -> Result<bool, Loss> {
        let (Some(epoch), Some(seq), Some(size)) = (entry.epoch, entry.seq, entry.size) else {
            return Err(Loss::Malformed);
        };
        if !valid(entry.price, size) || !matches!(entry.side, Side::Buy | Side::Sell) {
            return Err(Loss::Malformed);
        }
        let level = Level {
            seq,
            price: entry.price,
            size,
            side: entry.side,
        };
        match self.state {
            State::Missing => return Err(Loss::MissingSnapshot),
            State::Unverified => {}
            State::Verified {
                epoch: old,
                seq: last,
            } => {
                if epoch != old {
                    return Err(Loss::EpochChanged);
                }
                if seq <= last {
                    if self.snapshot.is_some_and(|s| seq <= s) {
                        return Ok(false);
                    }
                    let prev = self
                        .recent
                        .iter()
                        .rev()
                        .find(|item| item.seq == seq)
                        .ok_or(Loss::UnverifiableDuplicate)?;
                    return if *prev == level {
                        Ok(false)
                    } else {
                        Err(Loss::Conflict)
                    };
                }
                if last.checked_add(1) != Some(seq) {
                    return Err(Loss::Gap {
                        last,
                        received: seq,
                    });
                }
            }
        }
        self.state = State::Verified { epoch, seq };
        if self.recent.len() >= HISTORY {
            self.recent.pop_front();
        }
        self.recent.push_back(level);
        Ok(true)
    }
}

fn valid(price: Decimal, size: Decimal) -> bool {
    price > Decimal::ZERO && price < Decimal::ONE && size >= Decimal::ZERO
}

/// Never persist these cursors across a live reconnect. Serialization is for
/// deterministic checkpoint/restore at the same offset in a recording.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BookContinuity {
    market: B256,
    generation: u64,
    assets: Vec<Asset>,
}

impl BookContinuity {
    /// # Errors
    /// Reject missing markets, empty sets and ambiguous asset IDs.
    pub fn new(market: B256, generation: u64, ids: &[U256]) -> Result<Self, Loss> {
        if market.is_zero()
            || ids.is_empty()
            || ids
                .iter()
                .enumerate()
                .any(|(i, id)| id.is_zero() || ids[..i].contains(id))
        {
            return Err(Loss::WrongSubscription);
        }
        Ok(Self {
            market,
            generation,
            assets: ids
                .iter()
                .map(|&id| Asset {
                    id,
                    state: State::Missing,
                    snapshot: None,
                    recent: VecDeque::with_capacity(HISTORY),
                })
                .collect(),
        })
    }

    #[must_use]
    pub fn state(&self, id: U256) -> State {
        self.assets
            .iter()
            .find(|a| a.id == id)
            .map_or(State::Missing, |a| a.state)
    }
    /// Call on lag, parse failure or disconnect, and discard all corresponding levels.
    pub fn invalidate(&mut self) {
        for asset in &mut self.assets {
            asset.state = State::Missing;
            asset.snapshot = None;
            asset.recent.clear();
        }
    }

    /// # Errors
    /// Reject partial cursors, invalid levels and out-of-scope snapshots.
    pub fn snapshot(&mut self, generation: u64, book: &BookUpdate) -> Result<State, Loss> {
        if generation != self.generation {
            return Err(Loss::OldGeneration);
        }
        let result = self.replace(book);
        if result.is_err() {
            self.invalidate();
        }
        result
    }

    fn replace(&mut self, book: &BookUpdate) -> Result<State, Loss> {
        if self.market != book.market {
            return Err(Loss::WrongSubscription);
        }
        let asset = self
            .assets
            .iter_mut()
            .find(|a| a.id == book.asset_id)
            .ok_or(Loss::WrongSubscription)?;
        if book
            .bids
            .iter()
            .chain(&book.asks)
            .any(|l| !valid(l.price, l.size))
        {
            return Err(Loss::Malformed);
        }
        asset.state = match (book.epoch, book.seq) {
            (None, None) => State::Unverified,
            (Some(epoch), Some(seq)) => State::Verified { epoch, seq },
            _ => return Err(Loss::Malformed),
        };
        asset.snapshot = book.seq;
        asset.recent.clear();
        Ok(asset.state)
    }

    /// Retain only new levels in wire order. A gap invalidates the entire batch and
    /// clears all cursors before the caller can publish a prefix. Discard depth and
    /// obtain fresh snapshots on error. Old-generation traffic leaves state intact.
    ///
    /// # Errors
    /// Reports the reason continuity was lost.
    pub fn filter(&mut self, generation: u64, batch: &mut PriceChange) -> Result<(), Loss> {
        let mut result = if generation != self.generation {
            Err(Loss::OldGeneration)
        } else if batch.market != self.market {
            Err(Loss::WrongSubscription)
        } else if batch.price_changes.is_empty() {
            Err(Loss::Malformed)
        } else {
            Ok(())
        };
        batch.price_changes.retain(|entry| {
            if result.is_err() {
                return false;
            }
            match self
                .assets
                .iter_mut()
                .find(|a| a.id == entry.asset_id)
                .ok_or(Loss::WrongSubscription)
                .and_then(|a| a.apply(entry))
            {
                Ok(keep) => keep,
                Err(e) => {
                    result = Err(e);
                    false
                }
            }
        });
        if result.is_err() {
            batch.price_changes.clear();
            if result != Err(Loss::OldGeneration) {
                self.invalidate();
            }
        }
        result
    }
}
