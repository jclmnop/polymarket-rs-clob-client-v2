#![expect(
    clippy::module_name_repetitions,
    reason = "Configuration types intentionally mirror the module name for clarity"
)]

use std::time::Duration;

use backoff::{ExponentialBackoff, ExponentialBackoffBuilder};
use tokio_tungstenite::tungstenite::Message;

const DEFAULT_HEARTBEAT_INTERVAL_DURATION: Duration = Duration::from_secs(5);
const DEFAULT_HEARTBEAT_TIMEOUT_DURATION: Duration = Duration::from_secs(15);
const DEFAULT_INITIAL_BACKOFF_DURATION: Duration = Duration::from_secs(1);
const DEFAULT_MAX_BACKOFF_DURATION: Duration = Duration::from_secs(60);
const DEFAULT_BACKOFF_MULTIPLIER: f64 = 2.0;

#[derive(Debug, Clone, Copy, Default)]
pub enum HeartbeatType {
    #[default]
    Text,
    ControlFrame,
}

impl HeartbeatType {
    pub const BYTES: &[u8] = b"sdk";

    pub fn ping(self) -> Message {
        match self {
            HeartbeatType::Text => Message::Text("PING".into()),
            HeartbeatType::ControlFrame => Message::Ping(Self::BYTES.into()),
        }
    }
}

/// Configuration for WebSocket client behavior.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct Config {
    /// Interval for sending PING messages to keep connection alive
    pub heartbeat_interval: Duration,
    /// Maximum time to wait for PONG response before considering connection dead
    pub heartbeat_timeout: Duration,
    /// Reconnection strategy configuration
    pub reconnect: ReconnectConfig,
    /// Can be ignored. Set automatically internally when creating a connection.
    /// Overriding manually has no effect.
    pub heartbeat_type: HeartbeatType,
    /// Stop instead of reconnecting when a normal peer close reports all assets resolved.
    /// Enabled by the CLOB market client only; user and RTDS channels keep retrying.
    pub stop_on_market_resolution: bool,
    /// Maximum text frames waiting for the dedicated parser, excluding its current frame.
    /// Overflow terminates the logical connection instead of silently dropping data.
    pub parser_queue_capacity: usize,
    /// Maximum unparsed text bytes, including the frame currently being parsed.
    /// This is a wire-payload budget, not a bound on decoded objects or socket buffers.
    pub parser_queue_max_bytes: usize,
    /// Maximum time to finish accepted frames before a reconnect or terminal close.
    /// A timeout terminates the logical connection; old frames never cross a reconnect.
    /// Explicit shutdown is also subject to the connection's overall shutdown deadline.
    pub parser_drain_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            heartbeat_interval: DEFAULT_HEARTBEAT_INTERVAL_DURATION,
            heartbeat_timeout: DEFAULT_HEARTBEAT_TIMEOUT_DURATION,
            reconnect: ReconnectConfig::default(),
            heartbeat_type: HeartbeatType::Text,
            stop_on_market_resolution: false,
            parser_queue_capacity: 4096,
            parser_queue_max_bytes: 64 * 1024 * 1024,
            parser_drain_timeout: Duration::from_secs(5),
        }
    }
}

/// Configuration for automatic reconnection behavior.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct ReconnectConfig {
    /// Maximum number of reconnection attempts before giving up.
    /// `None` means infinite retries.
    pub max_attempts: Option<u32>,
    /// Initial backoff duration for first reconnection attempt
    pub initial_backoff: Duration,
    /// Maximum backoff duration
    pub max_backoff: Duration,
    /// Multiplier for exponential backoff
    pub backoff_multiplier: f64,
    /// Reset retry attempts/backoff only after a connection survives this duration.
    pub reset_after: Duration,
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            max_attempts: None, // Infinite reconnection by default
            initial_backoff: DEFAULT_INITIAL_BACKOFF_DURATION,
            max_backoff: DEFAULT_MAX_BACKOFF_DURATION,
            backoff_multiplier: DEFAULT_BACKOFF_MULTIPLIER,
            reset_after: Duration::from_secs(30),
        }
    }
}

impl From<ReconnectConfig> for ExponentialBackoff {
    fn from(config: ReconnectConfig) -> Self {
        ExponentialBackoffBuilder::default()
            .with_initial_interval(config.initial_backoff)
            .with_max_interval(config.max_backoff)
            .with_multiplier(config.backoff_multiplier)
            .with_max_elapsed_time(None) // We handle max attempts separately
            .build()
    }
}

#[cfg(test)]
mod tests {
    use backoff::backoff::Backoff as _;

    use super::*;

    #[test]
    fn backoff_sequence() {
        let config = ReconnectConfig::default();
        let mut backoff: ExponentialBackoff = config.into();

        // First backoff should be around initial_backoff (with some jitter)
        let first = backoff.next_backoff().unwrap();
        assert!(first >= Duration::from_millis(500) && first <= Duration::from_millis(1500));
    }

    #[test]
    fn backoff_respects_max() {
        let config = ReconnectConfig {
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(2),
            backoff_multiplier: 3.0,
            max_attempts: None,
            reset_after: Duration::from_secs(30),
        };
        let mut backoff: ExponentialBackoff = config.into();

        // Exhaust several iterations
        for _ in 0..10 {
            let _next = backoff.next_backoff();
        }

        // Should still return values capped at max
        let duration = backoff.next_backoff().unwrap();
        assert!(duration <= Duration::from_secs(3));
    }

    #[test]
    fn default_heartbeat_is_five_seconds() {
        let config = Config::default();
        assert_eq!(config.heartbeat_interval, Duration::from_secs(5));
    }
}
