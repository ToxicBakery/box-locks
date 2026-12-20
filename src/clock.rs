//! Queue clock and local time format helpers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, FixedOffset, Local, NaiveDate, NaiveDateTime, TimeZone};

/// Return current wall-clock time as epoch seconds.
pub fn real_now() -> f64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(dur) => dur.as_secs_f64(),
        Err(err) => -(err.duration().as_secs_f64()),
    }
}

/// Real, scaled, or manual clock for queue time.
#[derive(Debug, Clone)]
pub struct Clock {
    pub scale: f64,
    epoch: Option<f64>,
    manual: Option<Arc<Mutex<f64>>>,
}

impl Clock {
    pub fn new(scale: f64, epoch: Option<f64>) -> Result<Self, String> {
        if !scale.is_finite() || scale <= 0.0 {
            return Err(format!("clock scale must be positive: {scale}"));
        }
        if let Some(ep) = epoch {
            if !ep.is_finite() {
                return Err(format!("clock epoch must be finite: {ep}"));
            }
        }
        if scale != 1.0 && epoch.is_none() {
            return Err("set clock epoch when scale is not 1".to_string());
        }
        Ok(Self {
            scale,
            epoch,
            manual: None,
        })
    }

    /// Create a manual clock for unit tests.
    pub fn fake(start: f64, scale: f64) -> Result<Self, String> {
        let mut base = Self::new(scale, Some(start))?;
        base.manual = Some(Arc::new(Mutex::new(start)));
        Ok(base)
    }

    /// Advance a manual clock by duration queue seconds.
    pub fn advance(&self, duration: f64) {
        if let Some(ref cell) = self.manual {
            let mut guard = cell.lock().expect("clock mutex poisoned");
            *guard += duration;
        }
    }

    /// Return queue time in epoch seconds.
    pub fn now(&self) -> f64 {
        if let Some(ref cell) = self.manual {
            return *cell.lock().expect("clock mutex poisoned");
        }
        if self.scale == 1.0 {
            return real_now();
        }
        let ep = self.epoch.expect("scaled clock must have epoch");
        ep + (real_now() - ep) * self.scale
    }

    /// Sleep for duration queue seconds.
    pub fn sleep(&self, duration: f64) {
        if duration <= 0.0 {
            return;
        }
        if self.manual.is_some() {
            self.advance(duration);
            return;
        }
        let real_s = duration / self.scale;
        if real_s > 0.0 && real_s.is_finite() {
            std::thread::sleep(Duration::from_secs_f64(real_s));
        }
    }

    /// Convert duration queue seconds to real seconds.
    pub fn real(&self, duration: f64) -> f64 {
        duration / self.scale
    }

    /// Build a Clock from BOX_CLOCK_SCALE and BOX_CLOCK_EPOCH.
    pub fn from_env(env: &HashMap<String, String>) -> Result<Self, String> {
        let scale = match env.get("BOX_CLOCK_SCALE").map(String::as_str) {
            Some(raw) if !raw.is_empty() => raw
                .parse::<f64>()
                .map_err(|_| format!("bad BOX_CLOCK_SCALE: '{raw}'"))?,
            _ => 1.0,
        };
        let epoch = match env.get("BOX_CLOCK_EPOCH").map(String::as_str) {
            Some(raw) if !raw.is_empty() => Some(
                raw.parse::<f64>()
                    .map_err(|_| format!("bad BOX_CLOCK_EPOCH: '{raw}'"))?,
            ),
            _ => None,
        };
        Self::new(scale, epoch)
    }
}

fn to_local_dt(t: f64) -> DateTime<Local> {
    let whole_secs = t.floor() as i64;
    let dt_utc = DateTime::from_timestamp(whole_secs, 0)
        .unwrap_or_else(|| DateTime::from_timestamp(0, 0).expect("unix epoch valid"));
    dt_utc.with_timezone(&Local)
}

/// Format epoch seconds as local ISO text with UTC offset and whole seconds.
pub fn iso(t: f64) -> String {
    to_local_dt(t).format("%Y-%m-%dT%H:%M:%S%:z").to_string()
}

/// Format epoch seconds as local HH:MM text.
pub fn hhmm(t: f64) -> String {
    to_local_dt(t).format("%H:%M").to_string()
}

/// Format epoch seconds as local HH:MM:SS text.
pub fn hhmmss(t: f64) -> String {
    to_local_dt(t).format("%H:%M:%S").to_string()
}

/// Format epoch seconds as legacy local timestamp (%Y-%m-%d %H:%M:%S).
pub fn legacy_timestamp(t: f64) -> String {
    to_local_dt(t).format("%Y-%m-%d %H:%M:%S").to_string()
}

/// Convert a local NaiveDateTime to epoch seconds.
pub fn local_naive_to_epoch(naive: NaiveDateTime) -> Result<f64, String> {
    match Local.from_local_datetime(&naive) {
        chrono::LocalResult::Single(dt) => {
            Ok(dt.timestamp() as f64 + f64::from(dt.timestamp_subsec_nanos()) / 1e9)
        }
        chrono::LocalResult::Ambiguous(dt, _) => {
            Ok(dt.timestamp() as f64 + f64::from(dt.timestamp_subsec_nanos()) / 1e9)
        }
        chrono::LocalResult::None => Err(format!("invalid local datetime: {naive}")),
    }
}

/// Parse ISO text into epoch seconds; use local time when offset is absent.
pub fn parse_iso(text: &str) -> Result<f64, String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err("empty ISO time".to_string());
    }

    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp() as f64 + f64::from(dt.timestamp_subsec_nanos()) / 1e9);
    }

    // Try formats with explicit timezone offset (including space separator or %z without colon).
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%dT%H:%M:%S%.f%z",
        "%Y-%m-%d %H:%M:%S%.f%z",
        "%Y-%m-%dT%H:%M%:z",
        "%Y-%m-%d %H:%M%:z",
        "%Y-%m-%dT%H:%M%z",
        "%Y-%m-%d %H:%M%z",
    ] {
        if let Ok(dt) = DateTime::<FixedOffset>::parse_from_str(trimmed, fmt) {
            return Ok(dt.timestamp() as f64 + f64::from(dt.timestamp_subsec_nanos()) / 1e9);
        }
    }

    // Handle trailing Z/z with space separator or HH:MM.
    if let Some(stripped) = trimmed.strip_suffix('Z').or_else(|| trimmed.strip_suffix('z')) {
        let with_offset = format!("{stripped}+00:00");
        for fmt in [
            "%Y-%m-%dT%H:%M:%S%.f%:z",
            "%Y-%m-%d %H:%M:%S%.f%:z",
            "%Y-%m-%dT%H:%M%:z",
            "%Y-%m-%d %H:%M%:z",
        ] {
            if let Ok(dt) = DateTime::<FixedOffset>::parse_from_str(&with_offset, fmt) {
                return Ok(dt.timestamp() as f64 + f64::from(dt.timestamp_subsec_nanos()) / 1e9);
            }
        }
    }

    // Try naive datetime formats (interpreted in local timezone).
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(naive) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return local_naive_to_epoch(naive);
        }
    }

    // Try date-only format (YYYY-MM-DD -> local midnight).
    if let Ok(date) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        if let Some(naive) = date.and_hms_opt(0, 0, 0) {
            return local_naive_to_epoch(naive);
        }
    }

    Err(format!("invalid ISO time: '{text}'"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clock_validation() {
        assert!(Clock::new(0.0, None).is_err());
        assert!(Clock::new(-1.0, Some(100.0)).is_err());
        assert!(Clock::new(f64::NAN, Some(100.0)).is_err());
        assert!(Clock::new(2.0, None).is_err());
        assert!(Clock::new(1.0, None).is_ok());
        assert!(Clock::new(600.0, Some(1_800_000_000.0)).is_ok());
    }

    #[test]
    fn test_fake_clock() {
        let c = Clock::fake(1_800_000_000.0, 10.0).unwrap();
        assert_eq!(c.now(), 1_800_000_000.0);
        c.advance(45.0);
        assert_eq!(c.now(), 1_800_000_045.0);
        c.sleep(15.0);
        assert_eq!(c.now(), 1_800_000_060.0);
        assert!((c.real(100.0) - 10.0).abs() < 1e-9);
    }

    #[test]
    fn test_iso_round_trip() {
        let ts = 1_800_000_123.0;
        let text = iso(ts);
        let parsed = parse_iso(&text).unwrap();
        assert!((parsed - ts).abs() < 1e-6);
        assert_eq!(hhmm(ts).len(), 5);
        assert_eq!(hhmmss(ts).len(), 8);
    }

    #[test]
    fn test_parse_iso_variants() {
        let t1 = parse_iso("2026-12-14T10:00:05Z").unwrap();
        let t2 = parse_iso("2026-12-14T10:00:05+00:00").unwrap();
        assert!((t1 - t2).abs() < 1e-6);

        let t3 = parse_iso("2026-12-14 10:00:05").unwrap();
        let t4 = parse_iso("2026-12-14T10:00:05").unwrap();
        assert!((t3 - t4).abs() < 1e-6);

        assert!(parse_iso("2026-12-14").is_ok());
        assert!(parse_iso("not-a-date").is_err());
    }
}
