use crate::types::{
    parse_address, RpcReceipt, TransferType, BURN_V2_TOPIC, BURN_V3_TOPIC, DEAD_ADDRESS,
    MINT_V2_TOPIC, MINT_V3_TOPIC, PANCAKE_V3_SWAP_TOPIC, SWAP_V2_TOPIC, SWAP_V3_TOPIC,
    ZERO_ADDRESS,
};
use alloy_primitives::{Address, B256};
use std::collections::HashSet;
use std::str::FromStr;

fn is_swap_topic(topic: B256) -> bool {
    topic == SWAP_V2_TOPIC || topic == SWAP_V3_TOPIC || topic == PANCAKE_V3_SWAP_TOPIC
}

fn is_lp_liquidity_topic(topic: B256) -> bool {
    topic == MINT_V2_TOPIC
        || topic == BURN_V2_TOPIC
        || topic == MINT_V3_TOPIC
        || topic == BURN_V3_TOPIC
}

/// Conservatively classify an ERC-20 transfer event.
/// Strictly returns `TransferType::Unknown` whenever Buy/Sell/Transfer cannot be proven with high confidence.
pub fn classify_transfer(
    token_address: Address,
    from: Address,
    to: Address,
    receipt: Option<&RpcReceipt>,
    known_dex_pools: &HashSet<Address>,
    from_is_contract: Option<bool>,
    to_is_contract: Option<bool>,
) -> TransferType {
    // 1. Mint (100% certain)
    if from == ZERO_ADDRESS {
        return TransferType::Mint;
    }

    // 2. Burn (100% certain)
    if to == ZERO_ADDRESS || to == DEAD_ADDRESS {
        return TransferType::Burn;
    }

    // 3. Receipt-backed verification
    let Some(rcpt) = receipt else {
        // Without a receipt, we refuse to guess Buy/Sell or complex transfers.
        // Only classify as plain transfer if we positively verified BOTH endpoints are EOAs
        // and neither is a known DEX pool.
        if from_is_contract == Some(false)
            && to_is_contract == Some(false)
            && !known_dex_pools.contains(&from)
            && !known_dex_pools.contains(&to)
        {
            return TransferType::Transfer;
        }
        return TransferType::Unknown;
    };

    let mut from_emitted_swap = false;
    let mut to_emitted_swap = false;
    let mut from_emitted_lp = false;
    let mut to_emitted_lp = false;
    let mut any_swap_or_lp = false;

    for log in &rcpt.logs {
        let Some(first_topic) = log.topics.first() else {
            continue;
        };
        let Ok(topic0) = B256::from_str(first_topic) else {
            continue;
        };
        let Ok(emitter) = parse_address(&log.address) else {
            continue;
        };

        if is_swap_topic(topic0) {
            any_swap_or_lp = true;
            if emitter == from {
                from_emitted_swap = true;
            }
            if emitter == to {
                to_emitted_swap = true;
            }
        } else if is_lp_liquidity_topic(topic0) {
            any_swap_or_lp = true;
            if emitter == from {
                from_emitted_lp = true;
            }
            if emitter == to {
                to_emitted_lp = true;
            }
        }
    }

    // Liquidity add/remove on either side is NOT a Buy or Sell
    if from_emitted_lp || to_emitted_lp {
        return TransferType::Unknown;
    }

    // Ambiguous pool-to-pool swap / flash / multi-hop route
    if from_emitted_swap && to_emitted_swap {
        return TransferType::Unknown;
    }

    // Verified DEX Buy: tokens transferred OUT of a pool that emitted Swap in this tx
    if from_emitted_swap {
        return TransferType::Buy;
    }

    // Verified DEX Sell: tokens transferred INTO a pool that emitted Swap in this tx
    if to_emitted_swap {
        return TransferType::Sell;
    }

    // If any DEX pool is involved without a verified Swap event on that pool, stay conservative
    if any_swap_or_lp || known_dex_pools.contains(&from) || known_dex_pools.contains(&to) {
        return TransferType::Unknown;
    }

    // Direct call to the token contract itself (e.g., ERC-20 transfer / transferFrom) with no Swap/LP logs
    let tx_to_token = rcpt
        .to
        .as_deref()
        .and_then(|s| parse_address(s).ok())
        .map(|addr| addr == token_address)
        .unwrap_or(false);

    if tx_to_token {
        return TransferType::Transfer;
    }

    // Plain EOA-to-EOA transfer (e.g., via multisend or helper) with zero DEX logs
    if from_is_contract == Some(false) && to_is_contract == Some(false) {
        return TransferType::Transfer;
    }

    TransferType::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::RpcLog;
    use alloy_primitives::address;

    const TOKEN: Address = address!("8888cef3923385c7f90ade66d09f41fb16668888");
    const POOL: Address = address!("1111111111111111111111111111111111111111");
    const POOL2: Address = address!("2222222222222222222222222222222222222222");
    const USER_A: Address = address!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    const USER_B: Address = address!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    const ROUTER: Address = address!("10ed43c718714eb63d5aa57b78b54704e256024e");

    fn make_log(emitter: Address, topic0: B256) -> RpcLog {
        RpcLog {
            address: format!("{emitter:#x}"),
            topics: vec![format!("{topic0:#x}")],
            data: "0x".to_string(),
            block_number: None,
            transaction_hash: None,
            log_index: None,
            block_hash: None,
            removed: false,
            block_timestamp: None,
        }
    }

    #[test]
    fn test_mint_and_burn() {
        let pools = HashSet::new();
        assert_eq!(
            classify_transfer(TOKEN, ZERO_ADDRESS, USER_A, None, &pools, None, None),
            TransferType::Mint
        );
        assert_eq!(
            classify_transfer(TOKEN, USER_A, ZERO_ADDRESS, None, &pools, None, None),
            TransferType::Burn
        );
        assert_eq!(
            classify_transfer(TOKEN, USER_A, DEAD_ADDRESS, None, &pools, None, None),
            TransferType::Burn
        );
    }

    #[test]
    fn test_verified_dex_buy_and_sell() {
        let pools = HashSet::from([POOL]);
        let swap_rcpt = RpcReceipt {
            transaction_hash: "0x1".to_string(),
            from: Some(format!("{USER_A:#x}")),
            to: Some(format!("{ROUTER:#x}")),
            status: Some("0x1".to_string()),
            logs: vec![make_log(POOL, SWAP_V2_TOPIC)],
        };

        assert_eq!(
            classify_transfer(
                TOKEN,
                POOL,
                USER_A,
                Some(&swap_rcpt),
                &pools,
                Some(true),
                Some(false)
            ),
            TransferType::Buy
        );
        assert_eq!(
            classify_transfer(
                TOKEN,
                USER_A,
                POOL,
                Some(&swap_rcpt),
                &pools,
                Some(false),
                Some(true)
            ),
            TransferType::Sell
        );
    }

    #[test]
    fn test_lp_add_remove_not_misclassified_as_buy_or_sell() {
        let pools = HashSet::from([POOL]);
        let lp_rcpt = RpcReceipt {
            transaction_hash: "0x2".to_string(),
            from: Some(format!("{USER_A:#x}")),
            to: Some(format!("{ROUTER:#x}")),
            status: Some("0x1".to_string()),
            logs: vec![make_log(POOL, MINT_V2_TOPIC)],
        };
        assert_eq!(
            classify_transfer(
                TOKEN,
                USER_A,
                POOL,
                Some(&lp_rcpt),
                &pools,
                Some(false),
                Some(true)
            ),
            TransferType::Unknown
        );
    }

    #[test]
    fn test_pool_to_pool_ambiguous_is_unknown() {
        let pools = HashSet::from([POOL, POOL2]);
        let arb_rcpt = RpcReceipt {
            transaction_hash: "0x3".to_string(),
            from: Some(format!("{USER_A:#x}")),
            to: Some(format!("{ROUTER:#x}")),
            status: Some("0x1".to_string()),
            logs: vec![
                make_log(POOL, SWAP_V2_TOPIC),
                make_log(POOL2, PANCAKE_V3_SWAP_TOPIC),
            ],
        };
        assert_eq!(
            classify_transfer(
                TOKEN,
                POOL,
                POOL2,
                Some(&arb_rcpt),
                &pools,
                Some(true),
                Some(true)
            ),
            TransferType::Unknown
        );
    }

    #[test]
    fn test_direct_transfer_vs_unknown_contract() {
        let pools = HashSet::new();
        let direct_rcpt = RpcReceipt {
            transaction_hash: "0x4".to_string(),
            from: Some(format!("{USER_A:#x}")),
            to: Some(format!("{TOKEN:#x}")),
            status: Some("0x1".to_string()),
            logs: vec![],
        };
        assert_eq!(
            classify_transfer(
                TOKEN,
                USER_A,
                USER_B,
                Some(&direct_rcpt),
                &pools,
                None,
                None
            ),
            TransferType::Transfer
        );

        let router_rcpt = RpcReceipt {
            transaction_hash: "0x5".to_string(),
            from: Some(format!("{USER_A:#x}")),
            to: Some(format!("{ROUTER:#x}")),
            status: Some("0x1".to_string()),
            logs: vec![],
        };
        // Contract-to-contract or unknown router transfer with no swap proof -> Unknown
        assert_eq!(
            classify_transfer(
                TOKEN,
                ROUTER,
                USER_B,
                Some(&router_rcpt),
                &pools,
                Some(true),
                Some(false)
            ),
            TransferType::Unknown
        );
    }
}
