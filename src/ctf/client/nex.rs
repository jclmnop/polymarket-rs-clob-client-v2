//! Polygon binary markets on `PositionManager`. Values are integer base units.
//! Transfers come from the ERC-1155 ledger, never from a Router initiator field.
use super::{Client, CtfError};
use crate::{Result, error::Error};
use alloy::{
    primitives::{Address, B256, FixedBytes, U256, address},
    providers::Provider,
    sol,
};

pub const POSITION_MANAGER: Address = address!("0x006F54F7f9A22e0000CC2AB60031000000ae9fEF");
pub const ROUTER: Address = address!("0x12121212006e4CD160D18e3f00711DA5c3372600");

sol! {
    #[sol(rpc)]
    interface IPositionManager {
        function getPayout(uint256 positionId,uint256 amount) external view returns (uint256);
        function balanceOf(address account,uint256 positionId) external view returns (uint256);
        function isApprovedForAll(address account,address operator) external view returns (bool);
        event TransferSingle(address indexed operator,address indexed from,address indexed to,uint256 id,uint256 value);
        event TransferBatch(address indexed operator,address indexed from,address indexed to,uint256[] ids,uint256[] values);
    }
    #[sol(rpc)]
    interface IRouter {
        function split(bytes31 conditionId,uint256 amount) external;
        function merge(bytes31 conditionId,uint256 amount) external;
        function redeem(bytes31 conditionId,uint256 outcomeIndex,uint256 amount) external;
    }
}

/// Only the `BinaryModule` is supported by the binary account adapter.
///
/// # Errors
/// Refuse unsupported module IDs and non-zero padding before narrowing.
pub fn binary_condition(condition: B256) -> Result<FixedBytes<31>> {
    if condition[31] != 0 || condition[0] != 1 {
        return Err(Error::validation("invalid padded binary condition"));
    }
    Ok(FixedBytes::from_slice(&condition[..31]))
}

#[derive(Clone, Copy, Debug)]
pub enum Operation {
    Split,
    Merge,
    Redeem { index: u8 },
}

#[derive(Clone, Copy, Debug)]
pub struct Receipt {
    pub transaction_hash: B256,
    pub block_number: u64,
}

fn check_id(position: U256) -> Result<()> {
    let id = position.to_be_bytes::<32>();
    if id[0] != 1 || id[31] > 1 {
        return Err(Error::validation("unsupported binary position"));
    }
    Ok(())
}

impl<P: Provider + Clone> Client<P> {
    fn positions(&self) -> Result<IPositionManager::IPositionManagerInstance<&P>> {
        if !self.binary_positions {
            return Err(Error::validation(
                "binary positions require Polygon without negative risk",
            ));
        }
        Ok(IPositionManager::new(POSITION_MANAGER, &self.provider))
    }

    /// # Errors
    /// Unresolved conditions can revert. Propagate the failure, never substitute zero.
    pub async fn position_payout(&self, position: U256, amount: U256) -> Result<U256> {
        check_id(position)?;
        if amount.is_zero() {
            return Err(Error::validation("zero position amount"));
        }
        self.positions()?
            .getPayout(position, amount)
            .call()
            .await
            .map_err(|e| CtfError::ContractCall(format!("position payout unavailable: {e}")).into())
    }

    /// # Errors
    /// Reject unsupported positions, empty wallets and RPC failures.
    pub async fn position_balance(&self, wallet: Address, position: U256) -> Result<U256> {
        check_id(position)?;
        if wallet.is_zero() {
            return Err(Error::validation("empty wallet"));
        }
        self.positions()?
            .balanceOf(wallet, position)
            .call()
            .await
            .map_err(|e| {
                CtfError::ContractCall(format!("position balance unavailable: {e}")).into()
            })
    }

    /// # Errors
    /// Read only, without requesting any approval. Reject empty addresses or RPC failures.
    pub async fn position_approved(&self, wallet: Address, operator: Address) -> Result<bool> {
        if wallet.is_zero() || operator.is_zero() {
            return Err(Error::validation("empty wallet or operator"));
        }
        self.positions()?
            .isApprovedForAll(wallet, operator)
            .call()
            .await
            .map_err(|e| {
                CtfError::ContractCall(format!("position approval unavailable: {e}")).into()
            })
    }

    /// Send one Router call through the configured EOA or proxy. The caller must
    /// separately verify its wallet's token and collateral deltas from the receipt.
    ///
    /// # Errors
    /// Unsupported networks, negative risk, invalid amounts/conditions, transaction
    /// failures and missing receipts are errors. Never retry an ambiguous submission.
    pub async fn binary_operation(
        &self,
        operation: Operation,
        condition: B256,
        amount: U256,
    ) -> Result<Receipt> {
        if !self.binary_positions || amount.is_zero() {
            return Err(Error::validation("unsupported binary operation or amount"));
        }
        let id = binary_condition(condition)?;
        let router = IRouter::new(ROUTER, &self.provider);
        let pending = match operation {
            Operation::Split => self.send_call(router.split(id, amount)).await,
            Operation::Merge => self.send_call(router.merge(id, amount)).await,
            Operation::Redeem { index: idx @ 0..=1 } => {
                self.send_call(router.redeem(id, U256::from(idx), amount))
                    .await
            }
            Operation::Redeem { .. } => {
                return Err(Error::validation(
                    "binary redemption index must be zero or one",
                ));
            }
        }
        .map_err(CtfError::ContractCall)?;
        let transaction_hash = *pending.tx_hash();
        let receipt = pending.get_receipt().await.map_err(|e| {
            CtfError::ContractCall(format!("could not verify {transaction_hash}: {e}"))
        })?;
        if !receipt.status() || receipt.transaction_hash != transaction_hash {
            return Err(Error::validation(
                "Router transaction failed or receipt mismatched",
            ));
        }
        Ok(Receipt {
            transaction_hash,
            block_number: receipt
                .block_number
                .ok_or_else(|| Error::validation("missing receipt block number"))?,
        })
    }
}
