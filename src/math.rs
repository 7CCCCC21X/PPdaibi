use alloy_primitives::U256;
use anyhow::{bail, Context, Result};
use rust_decimal::Decimal;
use std::str::FromStr;

/// Compute 10^exp as a U256. Supports exponents up to 77 (U256::MAX ~ 1.15e77).
pub fn pow10_u256(exp: u8) -> Result<U256> {
    if exp > 77 {
        bail!("token decimals {} exceeds U256 capacity", exp);
    }
    let ten = U256::from(10u64);
    let mut acc = U256::from(1u64);
    for _ in 0..exp {
        acc = acc
            .checked_mul(ten)
            .context("overflow computing 10^decimals")?;
    }
    Ok(acc)
}

/// Insert ASCII thousand separators into a non-negative integer digit string.
#[allow(clippy::manual_is_multiple_of)]
pub fn insert_commas(int_part: &str) -> String {
    let bytes = int_part.as_bytes();
    let len = bytes.len();
    if len <= 3 {
        return int_part.to_string();
    }
    let mut out = String::with_capacity(len + (len - 1) / 3);
    for (i, &b) in bytes.iter().enumerate() {
        if i > 0 && (len - i) % 3 == 0 {
            out.push(',');
        }
        out.push(b as char);
    }
    out
}

/// Convert raw U256 token amount and `decimals` into an exact decimal string without commas
/// and without any floating-point rounding.
pub fn u256_to_exact_decimal_string(raw: U256, decimals: u8) -> String {
    if decimals == 0 {
        return raw.to_string();
    }
    let dec_usize = usize::from(decimals);
    let digits = raw.to_string();
    if digits.len() <= dec_usize {
        let zeros = "0".repeat(dec_usize - digits.len());
        let frac = format!("{zeros}{digits}");
        let trimmed = frac.trim_end_matches('0');
        if trimmed.is_empty() {
            "0".to_string()
        } else {
            format!("0.{trimmed}")
        }
    } else {
        let split = digits.len() - dec_usize;
        let (int_part, frac_part) = digits.split_at(split);
        let trimmed = frac_part.trim_end_matches('0');
        if trimmed.is_empty() {
            int_part.to_string()
        } else {
            format!("{int_part}.{trimmed}")
        }
    }
}

/// Format a raw U256 token amount into a human-readable string with thousand separators.
/// Preserves exact integer precision (no f64) and keeps fractional precision readable:
/// - If integer part > 0: up to 4 fractional digits (trailing zeros stripped).
/// - If integer part == 0 and raw > 0: keeps leading zeros plus up to 4 significant digits
///   (up to full `decimals` precision), so tiny non-zero transfers never silently display as "0".
pub fn format_token_amount(raw: U256, decimals: u8) -> String {
    if raw.is_zero() {
        return "0".to_string();
    }
    if decimals == 0 {
        return insert_commas(&raw.to_string());
    }

    let dec_usize = usize::from(decimals);
    let digits = raw.to_string();

    if digits.len() <= dec_usize {
        let leading_zeros = dec_usize - digits.len();
        // Keep all leading zeros plus up to 4 significant digits from `digits`
        let sig_take = digits.len().min(4);
        let sig_slice = &digits[..sig_take];
        let trimmed_sig = sig_slice.trim_end_matches('0');
        if trimmed_sig.is_empty() {
            return "0".to_string();
        }
        format!("0.{}{}", "0".repeat(leading_zeros), trimmed_sig)
    } else {
        let split = digits.len() - dec_usize;
        let (int_part, frac_part) = digits.split_at(split);
        let formatted_int = insert_commas(int_part);
        let max_frac = if int_part.len() >= 4 { 2 } else { 4 };
        let frac_slice = &frac_part[..frac_part.len().min(max_frac)];
        let trimmed = frac_slice.trim_end_matches('0');
        if trimmed.is_empty() {
            formatted_int
        } else {
            format!("{formatted_int}.{trimmed}")
        }
    }
}

/// Parse a human decimal string (optionally containing commas/whitespace, e.g. "1,000.5")
/// into raw U256 units for a token with `decimals` decimals using pure integer arithmetic.
pub fn parse_decimal_to_u256(input: &str, decimals: u8) -> Result<U256> {
    let cleaned: String = input
        .trim()
        .chars()
        .filter(|&c| c != ',' && c != '_')
        .collect();

    if cleaned.is_empty() {
        bail!("empty amount");
    }
    if cleaned.starts_with('-') {
        bail!("negative amount is not allowed");
    }
    let cleaned = cleaned.strip_prefix('+').unwrap_or(&cleaned);

    let mut parts = cleaned.split('.');
    let int_part = parts.next().unwrap_or("");
    let frac_part = parts.next();
    if parts.next().is_some() {
        bail!("invalid decimal format: multiple decimal points");
    }

    if int_part.is_empty() && frac_part.map(|f| f.is_empty()).unwrap_or(true) {
        bail!("invalid decimal format: no digits");
    }
    if !int_part.chars().all(|c| c.is_ascii_digit()) {
        bail!("invalid integer digits in amount");
    }
    let frac_str = frac_part.unwrap_or("");
    if !frac_str.chars().all(|c| c.is_ascii_digit()) {
        bail!("invalid fractional digits in amount");
    }

    let frac_trimmed = frac_str.trim_end_matches('0');
    let dec_usize = usize::from(decimals);
    if frac_trimmed.len() > dec_usize {
        bail!(
            "amount has {} fractional digits, exceeding token decimals {}",
            frac_trimmed.len(),
            decimals
        );
    }

    let int_u256 = if int_part.is_empty() {
        U256::ZERO
    } else {
        U256::from_str(int_part).context("integer amount overflows U256")?
    };

    let scale = pow10_u256(decimals)?;
    let scaled_int = int_u256
        .checked_mul(scale)
        .context("scaled amount overflows U256")?;

    let frac_u256 = if frac_trimmed.is_empty() {
        U256::ZERO
    } else {
        let padded = format!(
            "{}{}",
            frac_trimmed,
            "0".repeat(dec_usize - frac_trimmed.len())
        );
        U256::from_str(&padded).context("fractional amount overflows U256")?
    };

    scaled_int
        .checked_add(frac_u256)
        .context("total amount overflows U256")
}

/// Parse a decimal threshold into raw `U256` units for comparison against on-chain integer
/// amounts (`amount < threshold` / `amount >= threshold`). When the threshold has more non-zero
/// fractional digits than `decimals` (e.g. global threshold `100.5` applied to a 0-decimal token),
/// rounds **up** by 1 raw unit so comparisons remain mathematically exact (`amount < 100.5 <=> amount < 101`).
pub fn parse_decimal_threshold_ceil_u256(input: &str, decimals: u8) -> Result<U256> {
    let cleaned: String = input
        .trim()
        .chars()
        .filter(|&c| c != ',' && c != '_')
        .collect();
    if cleaned.is_empty() {
        bail!("empty decimal threshold");
    }
    if cleaned.starts_with('-') {
        bail!("negative threshold is not allowed");
    }
    let cleaned = cleaned.strip_prefix('+').unwrap_or(&cleaned);
    let mut parts = cleaned.split('.');
    let int_part = parts.next().unwrap_or("");
    let frac_part = parts.next();
    if parts.next().is_some() {
        bail!("invalid decimal format: multiple decimal points");
    }
    if int_part.is_empty() && frac_part.map(|f| f.is_empty()).unwrap_or(true) {
        bail!("invalid decimal format: no digits");
    }
    if !int_part.chars().all(|c| c.is_ascii_digit()) {
        bail!("invalid integer digits in threshold");
    }
    let frac_str = frac_part.unwrap_or("");
    if !frac_str.chars().all(|c| c.is_ascii_digit()) {
        bail!("invalid fractional digits in threshold");
    }

    let frac_trimmed = frac_str.trim_end_matches('0');
    let dec_usize = usize::from(decimals);

    let int_u256 = if int_part.is_empty() {
        U256::ZERO
    } else {
        U256::from_str(int_part).context("integer threshold overflows U256")?
    };
    let scale = pow10_u256(decimals)?;
    let scaled_int = int_u256
        .checked_mul(scale)
        .context("scaled threshold overflows U256")?;

    let (keep_frac, has_remainder) = if frac_trimmed.len() > dec_usize {
        (&frac_trimmed[..dec_usize], true)
    } else {
        (frac_trimmed, false)
    };

    let frac_u256 = if keep_frac.is_empty() {
        U256::ZERO
    } else {
        let padded = format!("{}{}", keep_frac, "0".repeat(dec_usize - keep_frac.len()));
        U256::from_str(&padded).context("fractional threshold overflows U256")?
    };

    let mut total = scaled_int
        .checked_add(frac_u256)
        .context("total threshold overflows U256")?;
    if has_remainder {
        total = total
            .checked_add(U256::from(1u64))
            .context("rounded threshold overflows U256")?;
    }
    Ok(total)
}

/// Normalize and validate a non-negative decimal threshold string (e.g. for `/min`).
pub fn normalize_decimal_string(input: &str) -> Result<String> {
    let cleaned: String = input
        .trim()
        .chars()
        .filter(|&c| c != ',' && c != '_')
        .collect();
    if cleaned.is_empty() {
        bail!("empty decimal string");
    }
    if cleaned.starts_with('-') {
        bail!("negative value not allowed");
    }
    let cleaned = cleaned.strip_prefix('+').unwrap_or(&cleaned);
    let mut parts = cleaned.split('.');
    let int_part = parts.next().unwrap_or("");
    let frac_part = parts.next();
    if parts.next().is_some() {
        bail!("multiple decimal points");
    }
    if int_part.is_empty() && frac_part.map(|f| f.is_empty()).unwrap_or(true) {
        bail!("no digits provided");
    }
    if !int_part.chars().all(|c| c.is_ascii_digit()) {
        bail!("invalid integer digits");
    }
    let frac = frac_part.unwrap_or("");
    if !frac.chars().all(|c| c.is_ascii_digit()) {
        bail!("invalid fractional digits");
    }

    let int_norm = int_part.trim_start_matches('0');
    let int_norm = if int_norm.is_empty() { "0" } else { int_norm };
    let frac_norm = frac.trim_end_matches('0');
    if int_norm.len() > 58 {
        bail!("integer part exceeds maximum supported 58 digits");
    }
    if frac_norm.len() > 36 {
        bail!("fractional part exceeds maximum supported 36 digits");
    }
    if frac_norm.is_empty() {
        Ok(int_norm.to_string())
    } else {
        Ok(format!("{int_norm}.{frac_norm}"))
    }
}

/// Compute USD valuation using exact fixed-point `Decimal` math (no f64).
pub fn compute_usd_value(raw_amount: U256, decimals: u8, price_usd: Decimal) -> Option<Decimal> {
    if price_usd.is_sign_negative() {
        return None;
    }
    let exact_str = u256_to_exact_decimal_string(raw_amount, decimals);
    // `rust_decimal::Decimal` holds up to ~28-29 significant digits.
    // If exact_str has more fractional digits than Decimal supports, truncate only excess
    // fractional precision safely without ever losing integer digits.
    let amount_dec = Decimal::from_str(&exact_str).or_else(|_| {
        if let Some((i, f)) = exact_str.split_once('.') {
            let max_f = 28usize.saturating_sub(i.len()).min(f.len());
            if max_f == 0 {
                Decimal::from_str(i)
            } else {
                Decimal::from_str(&format!("{i}.{}", &f[..max_f]))
            }
        } else {
            Err(rust_decimal::Error::ExceedsMaximumPossibleValue)
        }
    });
    amount_dec.ok()?.checked_mul(price_usd)
}

/// Format a USD `Decimal` value with `$` prefix and thousand separators.
pub fn format_usd(value: Decimal) -> String {
    let abs = value.abs();
    if abs.is_zero() {
        return "$0.00".to_string();
    }

    let one_cent = Decimal::new(1, 2); // 0.01
    if abs >= one_cent {
        let rounded = abs.round_dp(2);
        let s = format!("{rounded:.2}");
        if let Some((int_part, frac_part)) = s.split_once('.') {
            format!("${}.{}", insert_commas(int_part), frac_part)
        } else {
            format!("${}", insert_commas(&s))
        }
    } else {
        let tiny_floor = Decimal::new(1, 6); // 0.000001
        if abs < tiny_floor {
            return "<$0.000001".to_string();
        }
        let rounded = abs.round_dp(6).normalize();
        format!("${rounded}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_u256_exact_and_formatted_18_decimals() {
        let one_million = parse_decimal_to_u256("1,000,000", 18).unwrap();
        assert_eq!(
            one_million,
            U256::from(1_000_000u64) * U256::from(1_000_000_000_000_000_000u64)
        );
        assert_eq!(u256_to_exact_decimal_string(one_million, 18), "1000000");
        assert_eq!(format_token_amount(one_million, 18), "1,000,000");

        let precise = parse_decimal_to_u256("123456789012345678901234.56789", 18).unwrap();
        assert_eq!(
            u256_to_exact_decimal_string(precise, 18),
            "123456789012345678901234.56789"
        );
        assert_eq!(
            format_token_amount(precise, 18),
            "123,456,789,012,345,678,901,234.56"
        );
    }

    #[test]
    fn test_tiny_non_zero_transfer_never_displays_zero() {
        let one_wei = U256::from(1u64);
        assert_eq!(
            u256_to_exact_decimal_string(one_wei, 18),
            "0.000000000000000001"
        );
        assert_eq!(format_token_amount(one_wei, 18), "0.000000000000000001");

        let tiny = U256::from(123_456u64);
        assert_eq!(format_token_amount(tiny, 18), "0.0000000000001234");
    }

    #[test]
    fn test_zero_and_six_decimals() {
        assert_eq!(format_token_amount(U256::ZERO, 18), "0");
        assert_eq!(format_token_amount(U256::from(1234567u64), 0), "1,234,567");
        let usdt = parse_decimal_to_u256("9876.54321", 6).unwrap();
        assert_eq!(usdt, U256::from(9_876_543_210u64));
        assert_eq!(format_token_amount(usdt, 6), "9,876.54");
        let small = parse_decimal_to_u256("12.3456", 6).unwrap();
        assert_eq!(format_token_amount(small, 6), "12.3456");
    }

    #[test]
    fn test_parse_rejects_invalid() {
        assert!(parse_decimal_to_u256("-1", 18).is_err());
        assert!(parse_decimal_to_u256("1.1234567", 6).is_err());
        assert!(parse_decimal_to_u256("abc", 18).is_err());
        assert!(parse_decimal_to_u256("1.2.3", 18).is_err());
    }

    #[test]
    fn test_usd_valuation_and_formatting() {
        let amount = parse_decimal_to_u256("1250000", 18).unwrap();
        let price = Decimal::from_str("0.0125").unwrap();
        let usd = compute_usd_value(amount, 18, price).unwrap();
        assert_eq!(format_usd(usd), "$15,625.00");

        let tiny_usd = Decimal::from_str("0.00045").unwrap();
        assert_eq!(format_usd(tiny_usd), "$0.00045");

        let dust_usd = Decimal::from_str("0.0000001").unwrap();
        assert_eq!(format_usd(dust_usd), "<$0.000001");
    }
}
