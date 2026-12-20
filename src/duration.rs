//! Duration text parser and formatter with exact decimal half-up math.

const DEC_SCALE: u128 = 1_000_000_000_000; // 10^12 fractional precision

fn parse_decimal_scaled(text: &str) -> Result<u128, String> {
    if text.is_empty() {
        return Err("empty number".to_string());
    }
    let mut parts = text.split('.');
    let int_part_str = parts.next().unwrap_or("");
    let frac_part_str = parts.next();
    if parts.next().is_some() || int_part_str.is_empty() {
        return Err(format!("invalid number '{text}'"));
    }
    if !int_part_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid number '{text}'"));
    }
    let int_val: u128 = int_part_str
        .parse()
        .map_err(|_| format!("number out of range '{text}'"))?;

    let mut scaled = int_val
        .checked_mul(DEC_SCALE)
        .ok_or_else(|| format!("number out of range '{text}'"))?;

    if let Some(frac) = frac_part_str {
        if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("invalid number '{text}'"));
        }
        let mut factor = DEC_SCALE / 10;
        for b in frac.bytes() {
            if factor == 0 {
                break;
            }
            let digit = u128::from(b - b'0');
            scaled = scaled
                .checked_add(digit * factor)
                .ok_or_else(|| format!("number out of range '{text}'"))?;
            factor /= 10;
        }
    }
    Ok(scaled)
}

fn round_half_up_scaled(scaled: u128) -> Result<i64, String> {
    let rounded = (scaled + DEC_SCALE / 2) / DEC_SCALE;
    i64::try_from(rounded).map_err(|_| "duration out of range".to_string())
}

fn unit_info(unit: &str) -> Option<(u128, u8)> {
    match unit {
        "d" => Some((86_400, 0)),
        "h" => Some((3_600, 1)),
        "m" => Some((60, 2)),
        "s" => Some((1, 3)),
        _ => None,
    }
}

/// Parse a duration text into whole seconds, or None for inf.
pub fn parse_duration(
    text: &str,
    bare_unit: char,
    allow_inf: bool,
) -> Result<Option<i64>, String> {
    let bare_mult: u128 = match bare_unit {
        's' => 1,
        'm' => 60,
        _ => {
            return Err(format!(
                "bare_unit must be 's' or 'm', not '{bare_unit}'"
            ))
        }
    };

    let raw = text.trim().to_ascii_lowercase();
    if raw.is_empty() {
        return Err("duration text is empty".to_string());
    }

    if raw == "inf" {
        if allow_inf {
            return Ok(None);
        }
        return Err("inf is not valid when allow_inf is false".to_string());
    }

    if raw.starts_with('-') {
        return Err(format!("duration must not be negative: '{text}'"));
    }

    // Pure number without unit.
    if raw.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        let scaled = parse_decimal_scaled(&raw)?;
        let total = scaled
            .checked_mul(bare_mult)
            .ok_or_else(|| format!("duration out of range: '{text}'"))?;
        return Ok(Some(round_half_up_scaled(total)?));
    }

    let bytes = raw.as_bytes();
    let mut pos = 0usize;
    let mut prev_rank: Option<u8> = None;
    let mut total: u128 = 0;

    while pos < bytes.len() {
        let num_start = pos;
        let mut seen_dot = false;
        while pos < bytes.len() {
            let b = bytes[pos];
            if b.is_ascii_digit() {
                pos += 1;
            } else if b == b'.' && !seen_dot {
                seen_dot = true;
                pos += 1;
            } else {
                break;
            }
        }
        if pos == num_start {
            return Err(format!("invalid duration: '{text}'"));
        }
        let num_str = &raw[num_start..pos];

        let unit_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_lowercase() {
            pos += 1;
        }
        if pos == unit_start {
            return Err(format!("invalid duration: '{text}'"));
        }
        let unit_str = &raw[unit_start..pos];

        let (mult, rank) = unit_info(unit_str)
            .ok_or_else(|| format!("unknown duration unit '{unit_str}' in '{text}'"))?;

        if let Some(prev) = prev_rank {
            if rank == prev {
                return Err(format!("repeated duration unit '{unit_str}' in '{text}'"));
            }
            if rank < prev {
                return Err(format!("wrong unit order in duration: '{text}'"));
            }
        }
        prev_rank = Some(rank);

        let part_scaled = parse_decimal_scaled(num_str)?;
        let part_secs = part_scaled
            .checked_mul(mult)
            .ok_or_else(|| format!("duration out of range: '{text}'"))?;
        total = total
            .checked_add(part_secs)
            .ok_or_else(|| format!("duration out of range: '{text}'"))?;
    }

    if prev_rank.is_none() {
        return Err(format!("invalid duration: '{text}'"));
    }

    Ok(Some(round_half_up_scaled(total)?))
}

/// Format a duration in seconds as compact text.
pub fn format_duration(seconds: f64) -> String {
    if !seconds.is_finite() {
        return "0s".to_string();
    }
    // Use exact decimal string conversion of |seconds| to match Python Decimal(str(abs(seconds))).
    let abs_text = format!("{}", seconds.abs());
    let total: u64 = if let Ok(scaled) = parse_decimal_scaled(&abs_text) {
        ((scaled + DEC_SCALE / 2) / DEC_SCALE) as u64
    } else {
        (seconds.abs() + 0.5).floor() as u64
    };

    if total == 0 {
        return "0s".to_string();
    }

    let sign = if seconds < 0.0 { "-" } else { "" };
    if total < 60 {
        return format!("{sign}{total}s");
    }

    let hours = total / 3600;
    let rem = total % 3600;
    let minutes = rem / 60;
    let secs = rem % 60;

    let mut out = String::from(sign);
    if hours > 0 {
        out.push_str(&format!("{hours}h"));
    }
    if minutes > 0 {
        out.push_str(&format!("{minutes}m"));
    }
    if secs > 0 {
        out.push_str(&format!("{secs}s"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_duration_basic() {
        assert_eq!(parse_duration("30", 'm', false).unwrap(), Some(1800));
        assert_eq!(parse_duration("30", 's', false).unwrap(), Some(30));
        assert_eq!(parse_duration("1h30m", 'm', false).unwrap(), Some(5400));
        assert_eq!(parse_duration("1d2h3m4s", 's', false).unwrap(), Some(93784));
        assert_eq!(parse_duration("1.5m", 's', false).unwrap(), Some(90));
        assert_eq!(parse_duration("0.5s", 's', false).unwrap(), Some(1));
        assert_eq!(parse_duration("2.5s", 's', false).unwrap(), Some(3));
        assert_eq!(parse_duration("inf", 's', true).unwrap(), None);
        assert!(parse_duration("inf", 's', false).is_err());
    }

    #[test]
    fn test_parse_duration_errors() {
        assert!(parse_duration("", 'm', false).is_err());
        assert!(parse_duration("-5m", 'm', false).is_err());
        assert!(parse_duration("30m1h", 'm', false).is_err());
        assert!(parse_duration("10m5m", 'm', false).is_err());
        assert!(parse_duration("5w", 'm', false).is_err());
        assert!(parse_duration("1h30", 'm', false).is_err());
    }

    #[test]
    fn test_format_duration() {
        assert_eq!(format_duration(0.0), "0s");
        assert_eq!(format_duration(-0.4), "0s");
        assert_eq!(format_duration(0.5), "1s");
        assert_eq!(format_duration(59.0), "59s");
        assert_eq!(format_duration(60.0), "1m");
        assert_eq!(format_duration(90.0), "1m30s");
        assert_eq!(format_duration(3600.0), "1h");
        assert_eq!(format_duration(5400.0), "1h30m");
        assert_eq!(format_duration(5405.0), "1h30m5s");
        assert_eq!(format_duration(-90.0), "-1m30s");
    }
}
