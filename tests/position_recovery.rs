#![cfg(all(feature = "ctf", feature = "data"))]
use alloy::{
    primitives::{B256, U256, keccak256},
    providers::ProviderBuilder,
    sol_types::SolCall as _,
};
use httpmock::MockServer;
use polymarket_client_sdk_v2::{
    AMOY, POLYGON,
    ctf::{
        self,
        nex::{IRouter, Operation, POSITION_MANAGER, binary_condition},
    },
    data::{Client, positions_v2::Status},
    types::address,
};
use serde_json::json;

const CONDITION: B256 =
    alloy::primitives::b256!("01ee2e26ab71d0f05a6482d854cb3baacb000000000000000000000000000000");

#[test]
fn router_abi_and_condition_padding() -> anyhow::Result<()> {
    let id = binary_condition(CONDITION)?;
    let amount = U256::from(7_000_000);
    let index = U256::from(1);
    for (signature, data) in [
        (
            "split(bytes31,uint256)",
            IRouter::splitCall {
                conditionId: id,
                amount,
            }
            .abi_encode(),
        ),
        (
            "merge(bytes31,uint256)",
            IRouter::mergeCall {
                conditionId: id,
                amount,
            }
            .abi_encode(),
        ),
        (
            "redeem(bytes31,uint256,uint256)",
            IRouter::redeemCall {
                conditionId: id,
                outcomeIndex: index,
                amount,
            }
            .abi_encode(),
        ),
    ] {
        assert_eq!(data[..4], keccak256(signature)[..4]);
        assert_eq!(data[4..36], CONDITION[..]);
        assert_eq!(data[data.len() - 32..], amount.to_be_bytes::<32>());
        if signature.starts_with("redeem") {
            assert_eq!(data[36..68], index.to_be_bytes::<32>());
        }
    }
    let mut bad = CONDITION;
    bad[31] = 1;
    assert!(binary_condition(bad).is_err());
    bad[0] = 2;
    bad[31] = 0;
    assert!(binary_condition(bad).is_err());
    Ok(())
}

#[tokio::test]
async fn unresolved_is_distinct_from_zero_and_unavailable_routes_fail_locally() -> anyhow::Result<()>
{
    let server = MockServer::start();
    let provider = ProviderBuilder::new().connect(&server.base_url()).await?;
    let position = U256::from_be_bytes(CONDITION.0);
    let amount = U256::from(1_000_000);
    for unsupported in [
        ctf::Client::new(provider.clone(), AMOY)?,
        ctf::Client::with_neg_risk(provider.clone(), POLYGON)?,
    ] {
        assert!(
            unsupported
                .binary_operation(Operation::Merge, CONDITION, amount)
                .await
                .is_err()
        );
        assert!(unsupported.position_payout(position, amount).await.is_err());
    }
    let client = ctf::Client::new(provider, POLYGON)?;
    assert!(
        client
            .binary_operation(Operation::Redeem { index: 2 }, CONDITION, amount)
            .await
            .is_err()
    );
    assert!(
        client
            .binary_operation(Operation::Split, CONDITION, U256::ZERO)
            .await
            .is_err()
    );
    let selector = &keccak256("getPayout(uint256,uint256)").to_string()[..10];
    let mut ok = server.mock(|when, then| {
        when.path("/")
            .body_includes("eth_call")
            .body_includes(format!("{POSITION_MANAGER:#x}"))
            .body_includes(selector);
        then.json_body(json!({"jsonrpc":"2.0","id":0,"result":B256::ZERO}));
    });
    assert_eq!(client.position_payout(position, amount).await?, U256::ZERO);
    ok.assert_calls(1);
    ok.delete();
    let failed = server.mock(|when, then| {
        when.path("/").body_includes(selector);
        then.json_body(
            json!({"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"execution reverted"}}),
        );
    });
    assert!(client.position_payout(position, amount).await.is_err());
    failed.assert_calls(1);
    Ok(())
}

#[tokio::test]
async fn wallet_recovery_preserves_exact_numbers_and_opaque_cursors() -> anyhow::Result<()> {
    let server = MockServer::start();
    let client = Client::new(&server.base_url())?;
    let user = address!("0x1111111111111111111111111111111111111111");
    let cursor = "opaque+/==";
    let mut mocks = Vec::new();
    for id in ["1", "2"] {
        let first = id == "1";
        let row = json!({"proxy_wallet":user,"condition_id":CONDITION,"token_id":id,"outcome":"Up","outcome_index":0,
            "status":"REDEEMABLE","redeemable":true,"mergeable":false,"negative_risk":false,"slug":"example",
            "avg_price":0.38,"current_size":"EXACT","current_value":"1.50","total_pnl":-0.25,"realized_pnl":0,"entry_cost_usdc":1.75});
        let body=json!({"data":[row],"pagination":{"has_more":first,"next_cursor":first.then_some(cursor)}}).to_string().replace("\"EXACT\"","1000000000000.123456");
        mocks.push(server.mock(|when, then| {
            let req = when
                .path("/v2/positions")
                .query_param("user", format!("{user:#x}"))
                .query_param("condition", CONDITION.to_string())
                .query_param("status", "REDEEMABLE_LOST")
                .query_param_missing("offset")
                .query_param_missing("market");
            if first {
                req.query_param_missing("cursor");
            } else {
                req.query_param("cursor", cursor);
            }
            then.body(body);
        }));
    }
    let rows = client
        .wallet_positions(user, Some(CONDITION), Status::RedeemableLost)
        .await?;
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row.current_size.to_string(), "1000000000000.123456");
        assert_eq!(row.status, Status::Redeemable);
    }
    for mock in mocks {
        mock.assert_calls(1);
    }
    Ok(())
}
