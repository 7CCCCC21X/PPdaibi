use alloy_primitives::{address, b256, Address, B256, U256};
use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::str::FromStr;

pub const BSC_CHAIN_ID: u64 = 56;

/// keccak256("Transfer(address,address,uint256)")
pub const TRANSFER_EVENT_TOPIC: B256 =
    b256!("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef");

/// PancakeSwap V2 / Uniswap V2: Swap(address,uint256,uint256,uint256,uint256,address)
pub const SWAP_V2_TOPIC: B256 =
    b256!("d78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822");

/// Uniswap V3: Swap(address,address,int256,int256,uint160,uint128,int24)
pub const SWAP_V3_TOPIC: B256 =
    b256!("c42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67");

/// PancakeSwap V3: Swap(address,address,int256,int256,uint160,uint128,int24,uint128,uint128)
pub const PANCAKE_V3_SWAP_TOPIC: B256 =
    b256!("19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83");

/// V2 Mint(address,uint256,uint256)
pub const MINT_V2_TOPIC: B256 =
    b256!("4c209b5fc8ad50758f13e2e1088ba56a560dff690a1c6fef26394f4c03821c4f");

/// V2 Burn(address,uint256,uint256,address)
pub const BURN_V2_TOPIC: B256 =
    b256!("dccd412f0b1252819cb1fd330b93224ca42612892bb3f4f789976e6d81936496");

/// V3 Mint(address,address,int24,int24,uint128,uint256,uint256)
pub const MINT_V3_TOPIC: B256 =
    b256!("7a53080ba414158be7ec69b987b5fb7d07dee101fe85488f0853ae16239d0bde");

/// V3 Burn(address,int24,int24,uint128,uint256,uint256)
pub const BURN_V3_TOPIC: B256 =
    b256!("0c396cd989a39f4459b5fa1aed6a9a8dcdbc45908acfd67e028cd568da98982c");

pub const ZERO_ADDRESS: Address = address!("0000000000000000000000000000000000000000");
pub const DEAD_ADDRESS: Address = address!("000000000000000000000000000000000000dEaD");

pub const ERC20_NAME_SELECTOR: &str = "0x06fdde03";
pub const ERC20_SYMBOL_SELECTOR: &str = "0x95d89b41";
pub const ERC20_DECIMALS_SELECTOR: &str = "0x313ce567";
pub const ERC20_BALANCE_OF_PREFIX: &str = "0x70a08231";

/// Lowercase canonical 0x-prefixed hex representation of an Address (for DB keys).
pub fn address_key(addr: Address) -> String {
    format!("{addr:#x}")
}

/// EIP-55 checksummed 0x-prefixed address string (for display and copy).
pub fn address_checksum(addr: Address) -> String {
    addr.to_checksum(None)
}

/// Parse an Ethereum/BSC address string strictly.
pub fn parse_address(s: &str) -> Result<Address> {
    let trimmed = s.trim();
    Address::from_str(trimmed).with_context(|| format!("invalid BSC address: {trimmed}"))
}

/// Parse a BSC contract address from either a direct `0x...` address or a pasted explorer/DEX URL
/// (e.g. BscScan, DexScreener, GMGN, Ave.ai, PancakeSwap).
/// Strictly avoids slicing 64-hex tx hashes and rejects ambiguous inputs with multiple distinct addresses.
pub fn parse_token_input_address(raw: &str) -> Result<Address> {
    let trimmed = raw.trim();
    if let Ok(addr) = parse_address(trimmed) {
        return Ok(addr);
    }

    let bytes = trimmed.as_bytes();
    let mut found: Option<Address> = None;
    let mut i = 0usize;
    while i + 42 <= bytes.len() {
        if bytes[i] == b'0' && (bytes[i + 1] == b'x' || bytes[i + 1] == b'X') {
            let left_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
            let hex_ok = bytes[i + 2..i + 42].iter().all(|b| b.is_ascii_hexdigit());
            let right_ok = i + 42 == bytes.len() || !bytes[i + 42].is_ascii_hexdigit();
            if left_ok && hex_ok && right_ok {
                let candidate = &trimmed[i..i + 42];
                if let Ok(addr) = Address::from_str(candidate) {
                    if let Some(prev) = found {
                        if prev != addr {
                            bail!("input contains multiple distinct BSC addresses");
                        }
                    } else {
                        found = Some(addr);
                    }
                    i += 42;
                    continue;
                }
            }
        }
        i += 1;
    }

    found.ok_or_else(|| anyhow!("invalid BSC address: {trimmed}"))
}

/// Encode `balanceOf(address)` calldata.
pub fn encode_balance_of(account: Address) -> String {
    format!(
        "{}000000000000000000000000{}",
        ERC20_BALANCE_OF_PREFIX,
        hex::encode(account.as_slice())
    )
}

/// Decode hex string (with optional `0x` prefix) into bytes.
pub fn decode_hex_bytes(hex_str: &str) -> Result<Vec<u8>> {
    let stripped = hex_str
        .trim()
        .strip_prefix("0x")
        .or_else(|| hex_str.trim().strip_prefix("0X"))
        .unwrap_or(hex_str.trim());
    if stripped.is_empty() {
        return Ok(Vec::new());
    }
    hex::decode(stripped).context("invalid hex bytes")
}

/// Parse a `0x`-prefixed hex quantity into `u64`.
/// Rejects empty `"0x"` (valid Ethereum JSON-RPC zero is `"0x0"`).
pub fn parse_hex_u64(hex_str: &str) -> Result<u64> {
    let trimmed = hex_str.trim();
    let stripped = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if stripped.is_empty() {
        bail!("empty hex u64: {hex_str}");
    }
    u64::from_str_radix(stripped, 16).with_context(|| format!("invalid hex u64: {hex_str}"))
}

/// Parse a `0x`-prefixed hex quantity into `U256`.
/// Rejects empty `"0x"` (valid Ethereum JSON-RPC zero is `"0x0"`).
pub fn parse_hex_u256(hex_str: &str) -> Result<U256> {
    let trimmed = hex_str.trim();
    let stripped = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if stripped.is_empty() {
        bail!("empty hex U256: {hex_str}");
    }
    U256::from_str_radix(stripped, 16).with_context(|| format!("invalid hex U256: {hex_str}"))
}

fn sanitize_erc20_text(raw: &str, max_chars: usize) -> String {
    raw.trim_matches('\0')
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .chars()
        .take(max_chars)
        .collect()
}

/// Decode ABI-encoded `string` OR legacy `bytes32` return value from ERC-20 `name()` / `symbol()`.
pub fn decode_abi_string(hex_str: &str) -> Result<String> {
    let bytes = decode_hex_bytes(hex_str)?;
    if bytes.is_empty() {
        bail!("empty ABI string response");
    }

    // Standard dynamic ABI string: offset (32B) + length (32B) + utf8 bytes
    if bytes.len() >= 64 {
        let offset = U256::from_be_slice(&bytes[0..32]);
        if offset == U256::from(32u64) {
            let len_u256 = U256::from_be_slice(&bytes[32..64]);
            if let Ok(len) = usize::try_from(len_u256) {
                if let Some(slice) = bytes.get(64..).and_then(|rest| rest.get(..len)) {
                    let s = sanitize_erc20_text(&String::from_utf8_lossy(slice), 128);
                    if !s.is_empty() {
                        return Ok(s);
                    }
                }
            }
        }
    }

    // Fallback for legacy bytes32 tokens (e.g., MKR-style)
    if bytes.len() == 32 {
        let end = bytes.iter().position(|&b| b == 0).unwrap_or(32);
        let s = sanitize_erc20_text(&String::from_utf8_lossy(&bytes[..end]), 128);
        if !s.is_empty() {
            return Ok(s);
        }
    }

    Err(anyhow!("could not decode ABI string from {hex_str}"))
}

/// Decode ABI-encoded `uint8` (`decimals()`).
/// Rejects empty `"0x"` responses and values exceeding 77 (U256 base-10 scale limit).
pub fn decode_abi_u8(hex_str: &str) -> Result<u8> {
    let val = decode_abi_u256(hex_str)?;
    let dec = u8::try_from(val).map_err(|_| anyhow!("decimals value {val} exceeds u8"))?;
    if dec > 77 {
        bail!("decimals value {dec} exceeds maximum supported 77");
    }
    Ok(dec)
}

/// Decode ABI-encoded `uint256` (`balanceOf()`).
pub fn decode_abi_u256(hex_str: &str) -> Result<U256> {
    let bytes = decode_hex_bytes(hex_str)?;
    if bytes.is_empty() {
        bail!("empty ABI uint256 response");
    }
    if bytes.len() > 32 {
        bail!("ABI uint256 response too long: {} bytes", bytes.len());
    }
    Ok(U256::from_be_slice(&bytes))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferType {
    Transfer,
    Buy,
    Sell,
    Mint,
    Burn,
    Unknown,
}

impl TransferType {
    pub fn as_str(&self) -> &'static str {
        match self {
            TransferType::Transfer => "transfer",
            TransferType::Buy => "buy",
            TransferType::Sell => "sell",
            TransferType::Mint => "mint",
            TransferType::Burn => "burn",
            TransferType::Unknown => "unknown",
        }
    }

    pub fn zh_label(&self) -> &'static str {
        match self {
            TransferType::Transfer => "普通转账",
            TransferType::Buy => "买入",
            TransferType::Sell => "卖出",
            TransferType::Mint => "铸造",
            TransferType::Burn => "销毁",
            TransferType::Unknown => "未知",
        }
    }
}

impl FromStr for TransferType {
    type Err = ();
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Ok(match s {
            "transfer" => TransferType::Transfer,
            "buy" => TransferType::Buy,
            "sell" => TransferType::Sell,
            "mint" => TransferType::Mint,
            "burn" => TransferType::Burn,
            _ => TransferType::Unknown,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventSource {
    Ws,
    HttpBackfill,
}

impl EventSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            EventSource::Ws => "ws",
            EventSource::HttpBackfill => "http_backfill",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonitoredToken {
    /// Lowercase 0x address key
    pub address: String,
    /// EIP-55 checksummed address
    pub checksum_address: String,
    pub name: String,
    pub symbol: String,
    pub decimals: u8,
    /// Optional per-token override threshold (exact decimal string)
    pub min_transfer_amount: Option<String>,
    pub enabled: bool,
    pub added_by: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl MonitoredToken {
    pub fn parsed_address(&self) -> Result<Address> {
        parse_address(&self.address)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcLog {
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
    pub block_number: Option<String>,
    pub transaction_hash: Option<String>,
    pub log_index: Option<String>,
    pub block_hash: Option<String>,
    #[serde(default)]
    pub removed: bool,
    /// Newer Geth/BSC RPC nodes include blockTimestamp in log objects.
    pub block_timestamp: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ParsedTransferLog {
    pub token_address: Address,
    pub from: Address,
    pub to: Address,
    pub amount: U256,
    pub tx_hash: B256,
    pub log_index: u32,
    pub block_number: u64,
    pub block_hash: B256,
    pub block_timestamp: Option<u64>,
    pub removed: bool,
    pub detected_at_ms: i64,
    pub source: EventSource,
}

/// Strictly validate and parse an ERC-20 Transfer log.
/// Rejects pending logs (missing blockNumber/txHash/logIndex), non-Transfer topics,
/// ERC-721 4-topic Transfer logs, or malformed data payloads.
pub fn parse_transfer_log(
    log: &RpcLog,
    source: EventSource,
    detected_at_ms: i64,
) -> Option<ParsedTransferLog> {
    // ERC-20 Transfer has exactly 3 indexed topics: [topic0, from, to]
    if log.topics.len() != 3 {
        return None;
    }
    let topic0 = B256::from_str(&log.topics[0]).ok()?;
    if topic0 != TRANSFER_EVENT_TOPIC {
        return None;
    }

    let token_address = Address::from_str(&log.address).ok()?;
    let from_topic = B256::from_str(&log.topics[1]).ok()?;
    let to_topic = B256::from_str(&log.topics[2]).ok()?;
    let from = Address::from_slice(&from_topic.as_slice()[12..32]);
    let to = Address::from_slice(&to_topic.as_slice()[12..32]);

    let data_bytes = decode_hex_bytes(&log.data).ok()?;
    if data_bytes.len() != 32 {
        return None;
    }
    let amount = U256::from_be_slice(&data_bytes);

    let tx_hash = B256::from_str(log.transaction_hash.as_deref()?).ok()?;
    let block_hash = B256::from_str(log.block_hash.as_deref()?).ok()?;
    let block_number = parse_hex_u64(log.block_number.as_deref()?).ok()?;
    let log_index_u64 = parse_hex_u64(log.log_index.as_deref()?).ok()?;
    let log_index = u32::try_from(log_index_u64).ok()?;
    let block_timestamp = log
        .block_timestamp
        .as_deref()
        .and_then(|ts| parse_hex_u64(ts).ok());

    Some(ParsedTransferLog {
        token_address,
        from,
        to,
        amount,
        tx_hash,
        log_index,
        block_number,
        block_hash,
        block_timestamp,
        removed: log.removed,
        detected_at_ms,
        source,
    })
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcBlockHeader {
    pub number: String,
    pub hash: String,
    pub parent_hash: String,
    pub timestamp: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcReceipt {
    pub transaction_hash: String,
    pub from: Option<String>,
    pub to: Option<String>,
    pub status: Option<String>,
    #[serde(default)]
    pub logs: Vec<RpcLog>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferEventRecord {
    pub id: i64,
    pub tx_hash: String,
    pub log_index: i32,
    pub block_number: i64,
    pub block_hash: String,
    pub block_timestamp: i64,
    pub token_address: String,
    pub token_symbol: String,
    pub token_decimals: i16,
    pub from_address: String,
    pub to_address: String,
    pub amount_raw: String,
    pub amount_formatted: String,
    pub usd_value: Option<String>,
    pub transfer_type: String,
    pub is_whale: bool,
    pub from_balance: Option<String>,
    pub to_balance: Option<String>,
    pub detect_latency_ms: i64,
    pub source: String,
    pub notified: bool,
    pub filtered_out: bool,
    pub reorged: bool,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct NewTransferEvent {
    pub tx_hash: String,
    pub log_index: i32,
    pub block_number: i64,
    pub block_hash: String,
    pub block_timestamp: i64,
    pub token_address: String,
    pub token_symbol: String,
    pub token_decimals: i16,
    pub from_address: String,
    pub to_address: String,
    pub amount_raw: String,
    pub amount_formatted: String,
    pub usd_value: Option<String>,
    pub transfer_type: String,
    pub is_whale: bool,
    pub from_balance: Option<String>,
    pub to_balance: Option<String>,
    pub detect_latency_ms: i64,
    pub source: String,
    pub notified: bool,
    pub filtered_out: bool,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct RecentBlockRecord {
    pub block_number: i64,
    pub block_hash: String,
    pub parent_hash: String,
    pub block_timestamp: i64,
    pub processed_at: i64,
}

#[derive(Debug, Clone)]
pub struct NotificationRecord {
    pub id: i64,
    pub dedupe_key: String,
    pub chat_id: String,
    pub message_html: String,
    pub priority: i16,
    pub status: String,
    pub attempt_count: i32,
    pub ambiguous_count: i32,
    pub next_attempt_at: i64,
    pub lease_until: Option<i64>,
    pub telegram_message_id: Option<i64>,
    pub last_error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Default)]
pub struct QueueCounts {
    pub pending: i64,
    pub sending: i64,
    pub sent: i64,
    pub dead_letter: i64,
}

#[derive(Debug, Clone, Default)]
pub struct TransferTypeBreakdown {
    pub transfer: i64,
    pub buy: i64,
    pub sell: i64,
    pub mint: i64,
    pub burn: i64,
    pub unknown: i64,
}

#[derive(Debug, Clone, Default)]
pub struct StatsSummary {
    pub total_events: i64,
    pub today_events: i64,
    pub notified_events: i64,
    pub filtered_events: i64,
    pub reorged_events: i64,
    pub whale_events: i64,
    pub type_breakdown: TransferTypeBreakdown,
    pub queue: QueueCounts,
    pub ws_reconnects: i64,
    pub http_backfill_runs: i64,
    pub http_backfill_events: i64,
    pub rpc_errors: i64,
    pub notifications_sent: i64,
    pub notifications_failed: i64,
    pub last_event_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddressRule {
    /// Lowercase 0x address key
    pub address: String,
    /// EIP-55 checksummed address
    pub checksum_address: String,
    pub label: Option<String>,
    pub is_watched: bool,
    pub is_ignored: bool,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopAddressStat {
    pub address: String,
    pub label: Option<String>,
    pub tx_count: i64,
    pub total_usd: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PeriodSummary {
    pub hours: u32,
    pub token_address: Option<String>,
    pub token_symbol: Option<String>,
    pub total_events: i64,
    pub buy_count: i64,
    pub sell_count: i64,
    pub transfer_count: i64,
    pub mint_count: i64,
    pub burn_count: i64,
    pub unknown_count: i64,
    pub whale_count: i64,
    pub buy_usd_total: String,
    pub sell_usd_total: String,
    pub net_flow_usd: String,
    /// +1 net buy inflow, -1 net sell outflow, 0 neutral
    pub net_flow_sign: i8,
    /// Buy share of (Buy + Sell) USD volume in [0.0, 100.0], None when both are 0
    pub buy_ratio_pct: Option<f64>,
    pub total_usd_volume: String,
    pub top_senders: Vec<TopAddressStat>,
    pub top_receivers: Vec<TopAddressStat>,
}

#[derive(Debug, Clone, Default)]
pub struct TransferQueryFilter {
    pub limit: i64,
    /// Lowercase 0x token contract address filter
    pub token_address: Option<String>,
    /// Canonical transfer_type ("buy", "sell", "transfer", "mint", "burn", "unknown")
    pub transfer_type: Option<String>,
    /// Lowercase substring query matched against tx_hash, addresses, token_symbol
    pub query: Option<String>,
    /// Lowercase addresses whose address_rules label matched `query`
    pub matched_label_addresses: Vec<String>,
    pub whale_only: bool,
    pub watched_only: bool,
    /// Lowercase addresses currently marked `is_watched = true`
    pub watched_addresses: Vec<String>,
    pub hide_filtered: bool,
}

pub const ALL_TRANSFER_TYPES: [TransferType; 6] = [
    TransferType::Buy,
    TransferType::Sell,
    TransferType::Transfer,
    TransferType::Mint,
    TransferType::Burn,
    TransferType::Unknown,
];

/// Parse comma-separated transfer types (supports `all` or English/Chinese aliases).
pub fn parse_notify_types(raw: &str) -> Result<std::collections::HashSet<String>> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() || trimmed == "all" || trimmed == "全部" {
        return Ok(ALL_TRANSFER_TYPES
            .iter()
            .map(|t| t.as_str().to_string())
            .collect());
    }
    let mut set = std::collections::HashSet::new();
    for part in trimmed.split([',', ' ', '，']) {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        let canonical = match p {
            "buy" | "买入" => "buy",
            "sell" | "卖出" => "sell",
            "transfer" | "普通转账" | "转账" => "transfer",
            "mint" | "铸造" => "mint",
            "burn" | "销毁" => "burn",
            "unknown" | "未知" => "unknown",
            other => bail!(
                "无效的交易类型 '{other}'，支持: buy, sell, transfer, mint, burn, unknown 或 all"
            ),
        };
        set.insert(canonical.to_string());
    }
    if set.is_empty() {
        bail!("至少需要启用一种交易类型，或使用 all 启用全部类型");
    }
    Ok(set)
}

pub fn format_notify_types_csv(set: &std::collections::HashSet<String>) -> String {
    ALL_TRANSFER_TYPES
        .iter()
        .filter(|t| set.contains(t.as_str()))
        .map(|t| t.as_str())
        .collect::<Vec<_>>()
        .join(",")
}

/// Parse Beijing time (UTC+8) daily digest hours (e.g., "09,21" or "off"/"").
pub fn parse_daily_report_hours(raw: &str) -> Result<Vec<u8>> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() || trimmed == "off" || trimmed == "none" || trimmed == "关闭" {
        return Ok(Vec::new());
    }
    let mut hours = Vec::new();
    for part in trimmed.split([',', ' ', '，']) {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        let h: u8 = p
            .parse()
            .with_context(|| format!("无效的小时值 '{p}'，应为 0-23 的整数"))?;
        if h > 23 {
            bail!("小时值 {h} 超出范围 (0-23)");
        }
        if !hours.contains(&h) {
            hours.push(h);
        }
    }
    hours.sort_unstable();
    Ok(hours)
}

pub fn format_daily_report_hours(hours: &[u8]) -> String {
    hours
        .iter()
        .map(|h| format!("{h:02}"))
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decode_abi_string_standard_and_bytes32() {
        // Real Predict response from BSC
        let predict_hex = "0x000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000075072656469637400000000000000000000000000000000000000000000000000";
        assert_eq!(decode_abi_string(predict_hex).unwrap(), "Predict");

        // Legacy bytes32 "MKR\0..."
        let mkr_hex = "0x4d4b520000000000000000000000000000000000000000000000000000000000";
        assert_eq!(decode_abi_string(mkr_hex).unwrap(), "MKR");

        assert_eq!(
            decode_abi_u8("0x0000000000000000000000000000000000000000000000000000000000000012")
                .unwrap(),
            18
        );
    }

    #[test]
    fn test_parse_transfer_log_valid_and_rejects_erc721() {
        let log = RpcLog {
            address: "0x8888cef3923385c7f90ade66d09f41fb16668888".to_string(),
            topics: vec![
                format!("{TRANSFER_EVENT_TOPIC:#x}"),
                "0x0000000000000000000000001111111111111111111111111111111111111111".to_string(),
                "0x0000000000000000000000002222222222222222222222222222222222222222".to_string(),
            ],
            data: "0x0000000000000000000000000000000000000000000000000de0b6b3a7640000".to_string(),
            block_number: Some("0x100".to_string()),
            transaction_hash: Some(
                "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            ),
            log_index: Some("0x5".to_string()),
            block_hash: Some(
                "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(),
            ),
            removed: false,
            block_timestamp: Some("0x67000000".to_string()),
        };

        let parsed = parse_transfer_log(&log, EventSource::Ws, 1728053248500).unwrap();
        assert_eq!(parsed.amount, U256::from(1_000_000_000_000_000_000u64));
        assert_eq!(parsed.block_number, 256);
        assert_eq!(parsed.log_index, 5);
        assert_eq!(parsed.block_timestamp, Some(0x67000000));

        // ERC-721 Transfer has 4 topics and empty data -> must be rejected
        let mut nft_log = log.clone();
        nft_log
            .topics
            .push("0x0000000000000000000000000000000000000000000000000000000000000001".to_string());
        nft_log.data = "0x".to_string();
        assert!(parse_transfer_log(&nft_log, EventSource::Ws, 0).is_none());
    }

    #[test]
    fn test_parse_token_input_address() {
        let expected = address!("8888cef3923385c7f90ade66d09f41fb16668888");
        assert_eq!(
            parse_token_input_address("0x8888cef3923385c7f90ade66d09f41fb16668888").unwrap(),
            expected
        );
        assert_eq!(
            parse_token_input_address(
                "https://bscscan.com/token/0x8888cef3923385c7f90ade66d09f41fb16668888"
            )
            .unwrap(),
            expected
        );
        assert_eq!(
            parse_token_input_address(
                "https://ave.ai/token/0x8888cef3923385c7f90ade66d09f41fb16668888-bsc"
            )
            .unwrap(),
            expected
        );
        assert_eq!(
            parse_token_input_address(
                "https://pancakeswap.finance/swap?outputCurrency=0x8888cef3923385c7f90ade66d09f41fb16668888&chain=bsc"
            )
            .unwrap(),
            expected
        );
        // Must NOT slice a 64-hex tx hash into a 40-hex address
        assert!(parse_token_input_address(
            "https://bscscan.com/tx/0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        )
        .is_err());
        // Must reject ambiguous input with 2 distinct addresses
        assert!(parse_token_input_address(
            "0x8888cef3923385c7f90ade66d09f41fb16668888 0x55d398326f99059ff775485246999027b3197955"
        )
        .is_err());
    }
}
