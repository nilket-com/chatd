//! Per-sender dual token-bucket rate limiter for `Request::Send`.
//! Refill uses exact integer arithmetic on a monotonic clock at runtime; startup seeding replays
//! accepted message timestamps from the last hour and anchors each bucket to the startup instant.

use std::collections::HashMap;
use std::time::Instant;

const MINUTE_NS: u128 = 60_000_000_000;
const HOUR_NS: u128 = 3_600_000_000_000;
const NS_PER_MS: u128 = 1_000_000;

/// Per-sender limits for the two coupled buckets; 0 disables a bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendLimits {
	pub per_min: u32,
	pub per_hour: u32,
}

/// Returned when a new send is refused because at least one enabled bucket has fewer than 1 token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitHit {
	/// Human label of the binding bucket (for example `"8/min"` or `"32/hr"`).
	pub limit: String,
	/// Minimum wait (in milliseconds, at least 1) until every enabled bucket holds at least 1 token.
	pub retry_after_ms: u64,
	/// True only for the first rejection in this sender's current exhausted episode.
	pub log_first: bool,
}

/// Token bucket scaled by `window_ns`, so 1 token equals `window_ns` units and refilling over
/// `elapsed_ns` adds `elapsed_ns * capacity` units with no floating-point rounding drift.
#[derive(Debug, Clone)]
struct Bucket {
	units: u128,
	last_refill: Instant,
}

impl Bucket {
	fn full(capacity: u32, window_ns: u128, now: Instant) -> Self {
		Self { units: u128::from(capacity).saturating_mul(window_ns), last_refill: now }
	}

	fn refill_elapsed_ns(&mut self, capacity: u32, window_ns: u128, elapsed_ns: u128) {
		let cap_units = u128::from(capacity).saturating_mul(window_ns);
		let gain = elapsed_ns.saturating_mul(u128::from(capacity));
		self.units = self.units.saturating_add(gain).min(cap_units);
	}

	fn refill(&mut self, capacity: u32, window_ns: u128, now: Instant) {
		let elapsed_ns = now.saturating_duration_since(self.last_refill).as_nanos();
		self.refill_elapsed_ns(capacity, window_ns, elapsed_ns);
		if now > self.last_refill {
			self.last_refill = now;
		}
	}

	fn retry_after_ms(&self, capacity: u32, window_ns: u128) -> Option<u64> {
		if self.units >= window_ns {
			return None;
		}
		let cap = u128::from(capacity);
		let deficit = window_ns - self.units;
		let wait_ns = deficit.div_ceil(cap);
		let wait_ms = wait_ns.div_ceil(NS_PER_MS).max(1);
		Some(u64::try_from(wait_ms).unwrap_or(u64::MAX))
	}

	fn debit(&mut self, window_ns: u128) {
		self.units = self.units.saturating_sub(window_ns);
	}
}

#[derive(Debug, Clone)]
struct SenderState {
	minute: Option<Bucket>,
	hour: Option<Bucket>,
	in_episode: bool,
	suppressed: u64,
}

impl SenderState {
	fn new(limits: SendLimits, now: Instant) -> Self {
		Self {
			minute: (limits.per_min > 0).then(|| Bucket::full(limits.per_min, MINUTE_NS, now)),
			hour: (limits.per_hour > 0).then(|| Bucket::full(limits.per_hour, HOUR_NS, now)),
			in_episode: false,
			suppressed: 0,
		}
	}

	fn ensure_and_refill(&mut self, limits: SendLimits, now: Instant) {
		if limits.per_min > 0 {
			self.minute.get_or_insert_with(|| Bucket::full(limits.per_min, MINUTE_NS, now)).refill(limits.per_min, MINUTE_NS, now);
		} else {
			self.minute = None;
		}
		if limits.per_hour > 0 {
			self.hour.get_or_insert_with(|| Bucket::full(limits.per_hour, HOUR_NS, now)).refill(limits.per_hour, HOUR_NS, now);
		} else {
			self.hour = None;
		}
	}
}

#[derive(Debug, Default)]
pub struct RateLimiter {
	senders: HashMap<String, SenderState>,
}

impl RateLimiter {
	pub fn new() -> Self {
		Self::default()
	}

	/// Checks whether `sender` has at least one token in every enabled bucket at monotonic time `now`.
	/// Does not debit tokens. On rejection, tracks consecutive rejections for log damping.
	pub fn check(&mut self, sender: &str, limits: SendLimits, now: Instant) -> Result<(), RateLimitHit> {
		if limits.per_min == 0 && limits.per_hour == 0 {
			return Ok(());
		}
		let state = self.senders.entry(sender.to_string()).or_insert_with(|| SenderState::new(limits, now));
		state.ensure_and_refill(limits, now);
		let min_wait = state.minute.as_ref().and_then(|b| b.retry_after_ms(limits.per_min, MINUTE_NS));
		let hour_wait = state.hour.as_ref().and_then(|b| b.retry_after_ms(limits.per_hour, HOUR_NS));
		let hit = match (min_wait, hour_wait) {
			(None, None) => return Ok(()),
			(Some(m), None) => (format!("{}/min", limits.per_min), m),
			(None, Some(h)) => (format!("{}/hr", limits.per_hour), h),
			(Some(m), Some(h)) => {
				if h >= m {
					(format!("{}/hr", limits.per_hour), h)
				} else {
					(format!("{}/min", limits.per_min), m)
				}
			}
		};
		let log_first = !state.in_episode;
		if state.in_episode {
			state.suppressed = state.suppressed.saturating_add(1);
		} else {
			state.in_episode = true;
			state.suppressed = 0;
		}
		Err(RateLimitHit { limit: hit.0, retry_after_ms: hit.1, log_first })
	}

	/// Debits one token from each enabled bucket after a fresh message commits, resets any active
	/// rejection episode, and returns the count of suppressed rejections since the first logged one.
	pub fn record(&mut self, sender: &str, limits: SendLimits, now: Instant) -> u64 {
		if limits.per_min == 0 && limits.per_hour == 0 {
			if let Some(state) = self.senders.get_mut(sender) {
				let suppressed = state.suppressed;
				state.in_episode = false;
				state.suppressed = 0;
				return suppressed;
			}
			return 0;
		}
		let state = self.senders.entry(sender.to_string()).or_insert_with(|| SenderState::new(limits, now));
		state.ensure_and_refill(limits, now);
		if let Some(b) = state.minute.as_mut() {
			b.debit(MINUTE_NS);
		}
		if let Some(b) = state.hour.as_mut() {
			b.debit(HOUR_NS);
		}
		let suppressed = state.suppressed;
		state.in_episode = false;
		state.suppressed = 0;
		suppressed
	}

	/// Seeds per-sender buckets on daemon startup by replaying accepted message timestamps from the
	/// last hour chronologically using clamped non-negative wall deltas, then anchors `last_refill`
	/// to monotonic `now`.
	pub fn seed_from_history(&mut self, events: &[(String, i64)], wall_now_ms: i64, limits_for: impl Fn(&str) -> SendLimits, now: Instant) {
		let cutoff = wall_now_ms.saturating_sub(3_600_000);
		let mut by_sender: HashMap<&str, Vec<i64>> = HashMap::new();
		for (sender, ts) in events {
			if *ts > cutoff {
				by_sender.entry(sender.as_str()).or_default().push(*ts);
			}
		}
		for (sender, mut timestamps) in by_sender {
			let limits = limits_for(sender);
			if limits.per_min == 0 && limits.per_hour == 0 {
				continue;
			}
			timestamps.sort_unstable();
			let mut state = SenderState::new(limits, now);
			let mut prev_ts: Option<i64> = None;
			for ts in timestamps {
				let clamped_ts = ts.min(wall_now_ms);
				if let Some(prev) = prev_ts {
					let delta_ns = u128::try_from(clamped_ts.saturating_sub(prev)).unwrap_or(0).saturating_mul(NS_PER_MS);
					if let Some(b) = state.minute.as_mut() {
						b.refill_elapsed_ns(limits.per_min, MINUTE_NS, delta_ns);
					}
					if let Some(b) = state.hour.as_mut() {
						b.refill_elapsed_ns(limits.per_hour, HOUR_NS, delta_ns);
					}
				}
				if let Some(b) = state.minute.as_mut() {
					b.debit(MINUTE_NS);
				}
				if let Some(b) = state.hour.as_mut() {
					b.debit(HOUR_NS);
				}
				prev_ts = Some(clamped_ts);
			}
			if let Some(last) = prev_ts {
				let tail_ns = u128::try_from(wall_now_ms.saturating_sub(last)).unwrap_or(0).saturating_mul(NS_PER_MS);
				if let Some(b) = state.minute.as_mut() {
					b.refill_elapsed_ns(limits.per_min, MINUTE_NS, tail_ns);
					b.last_refill = now;
				}
				if let Some(b) = state.hour.as_mut() {
					b.refill_elapsed_ns(limits.per_hour, HOUR_NS, tail_ns);
					b.last_refill = now;
				}
			}
			self.senders.insert(sender.to_string(), state);
		}
	}
}

/// Compact rounded-up retry duration for human error messages (`1s`, `8s`, `2m45s`, `1h1m`).
pub fn retry_duration(ms: u64) -> String {
	let seconds = ms.div_ceil(1000).max(1);
	match seconds {
		1..60 => format!("{seconds}s"),
		60..3600 => format!("{}m{}s", seconds / 60, seconds % 60),
		_ => format!("{}h{}m", seconds / 3600, (seconds % 3600) / 60),
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use super::*;

	const DEFAULT: SendLimits = SendLimits { per_min: 8, per_hour: 32 };

	#[test]
	fn burst_refill_and_non_debit_on_rejection() {
		let mut rl = RateLimiter::new();
		let t0 = Instant::now();
		for _ in 0..8 {
			assert!(rl.check("codex", DEFAULT, t0).is_ok());
			assert_eq!(rl.record("codex", DEFAULT, t0), 0);
		}
		let hit = rl.check("codex", DEFAULT, t0).unwrap_err();
		assert_eq!(hit.limit, "8/min");
		assert_eq!(hit.retry_after_ms, 7_500);
		assert!(hit.log_first);
		// Repeated rejections at the same instant do not debit tokens or increase retry_after_ms.
		let second = rl.check("codex", DEFAULT, t0).unwrap_err();
		assert_eq!(second.retry_after_ms, 7_500);
		assert!(!second.log_first);
		// Waiting 1 ms short of refill still refuses; waiting the exact retry_after_ms admits.
		let almost = rl.check("codex", DEFAULT, t0 + Duration::from_millis(7_499)).unwrap_err();
		assert_eq!(almost.retry_after_ms, 1);
		assert!(!almost.log_first);
		let t_ok = t0 + Duration::from_millis(7_500);
		assert!(rl.check("codex", DEFAULT, t_ok).is_ok());
		// Two suppressed rejections happened after the first logged rejection.
		assert_eq!(rl.record("codex", DEFAULT, t_ok), 2);
		// Episode reset: the next rejection logs again.
		let next = rl.check("codex", DEFAULT, t_ok).unwrap_err();
		assert!(next.log_first);
		assert_eq!(next.retry_after_ms, 7_500);
	}

	#[test]
	fn hourly_cap_binds_over_minute_bucket_when_drained() {
		let mut rl = RateLimiter::new();
		let t0 = Instant::now();
		let limits = SendLimits { per_min: 8, per_hour: 10 };
		// Drain 8 immediately, wait 60s so minute bucket refills completely (8 tokens), send 2 more.
		for _ in 0..8 {
			rl.check("claude", limits, t0).unwrap();
			rl.record("claude", limits, t0);
		}
		let t1 = t0 + Duration::from_secs(60);
		// In 60s the hour bucket (10/hr) refilled 10/60 = 1/6 token, so after 2 more sends it has 1/6 token left.
		for _ in 0..2 {
			rl.check("claude", limits, t1).unwrap();
			rl.record("claude", limits, t1);
		}
		// Minute bucket still has 6 tokens, but hour bucket needs 5/6 of 360s = 300s.
		let hit = rl.check("claude", limits, t1).unwrap_err();
		assert_eq!(hit.limit, "10/hr");
		assert_eq!(hit.retry_after_ms, 300_000);
		assert!(rl.check("claude", limits, t1 + Duration::from_millis(299_999)).is_err());
		let t2 = t1 + Duration::from_millis(300_000);
		assert!(rl.check("claude", limits, t2).is_ok());
		rl.record("claude", limits, t2);
	}

	#[test]
	fn zero_disables_each_bucket_independently_and_senders_are_isolated() {
		let mut rl = RateLimiter::new();
		let t0 = Instant::now();
		let no_min = SendLimits { per_min: 0, per_hour: 2 };
		for _ in 0..2 {
			rl.check("a", no_min, t0).unwrap();
			rl.record("a", no_min, t0);
		}
		assert_eq!(rl.check("a", no_min, t0).unwrap_err().limit, "2/hr");

		let no_hour = SendLimits { per_min: 2, per_hour: 0 };
		for _ in 0..2 {
			rl.check("b", no_hour, t0).unwrap();
			rl.record("b", no_hour, t0);
		}
		assert_eq!(rl.check("b", no_hour, t0).unwrap_err().limit, "2/min");

		let unlimited = SendLimits { per_min: 0, per_hour: 0 };
		for _ in 0..50 {
			rl.check("sluice", unlimited, t0).unwrap();
			rl.record("sluice", unlimited, t0);
		}
		// Senders do not affect one another.
		assert!(rl.check("c", DEFAULT, t0).is_ok());
	}

	#[test]
	fn startup_seeding_replays_last_hour_and_clamps_clock_skew() {
		let mut rl = RateLimiter::new();
		let wall_now = 10_000_000i64;
		let now = Instant::now();
		let mut events = vec![
			// Older than 1 hour: ignored.
			("codex".to_string(), wall_now - 3_600_001),
		];
		// 8 sends 3 seconds ago drain the minute bucket; 3 seconds of tail refill yields 0.4 tokens.
		for _ in 0..8 {
			events.push(("codex".to_string(), wall_now - 3_000));
		}
		// Future-skewed timestamps are clamped to wall_now without panicking.
		events.push(("skewed".to_string(), wall_now + 50_000));
		events.push(("skewed".to_string(), wall_now + 60_000));
		rl.seed_from_history(&events, wall_now, |_| DEFAULT, now);
		let hit = rl.check("codex", DEFAULT, now).unwrap_err();
		assert_eq!(hit.limit, "8/min");
		// 7500 - 3000 = 4500 ms remaining until 1 token.
		assert_eq!(hit.retry_after_ms, 4_500);
		assert!(rl.check("codex", DEFAULT, now + Duration::from_millis(4_500)).is_ok());
		// Skewed sender used 2 of 8 tokens, so 6 remain.
		for _ in 0..6 {
			rl.check("skewed", DEFAULT, now).unwrap();
			rl.record("skewed", DEFAULT, now);
		}
		assert!(rl.check("skewed", DEFAULT, now).is_err());
	}

	#[test]
	fn retry_duration_rounds_up_to_compact_units() {
		assert_eq!(retry_duration(1), "1s");
		assert_eq!(retry_duration(1_000), "1s");
		assert_eq!(retry_duration(7_500), "8s");
		assert_eq!(retry_duration(112_500), "1m53s");
		assert_eq!(retry_duration(3_600_000), "1h0m");
	}

	#[test]
	fn rejection_by_one_bucket_never_debits_the_other_bucket() {
		let mut rl = RateLimiter::new();
		let t0 = Instant::now();
		let limits = SendLimits { per_min: 2, per_hour: 3 };
		for _ in 0..2 {
			rl.check("codex", limits, t0).unwrap();
			rl.record("codex", limits, t0);
		}
		// Five rejections on the minute bucket must not debit the remaining hour token.
		for _ in 0..5 {
			assert_eq!(rl.check("codex", limits, t0).unwrap_err().limit, "2/min");
		}
		let t1 = t0 + Duration::from_secs(60);
		assert!(rl.check("codex", limits, t1).is_ok());
		assert_eq!(rl.record("codex", limits, t1), 4);
	}
}
