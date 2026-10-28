#![expect(
    clippy::module_name_repetitions,
    reason = "Error types include the module name to indicate their scope"
)]

use std::error::Error as StdError;
use std::fmt;

/// WebSocket error variants.
#[non_exhaustive]
#[derive(Debug)]
pub enum WsError {
    /// Error connecting to or communicating with the WebSocket server
    Connection(tokio_tungstenite::tungstenite::Error),
    /// Error parsing a WebSocket message
    MessageParse(serde_json::Error),
    /// A bounded subscription receiver lost messages; rebuild state before resubscribing.
    SubscriptionLagged { missed: u64 },
    /// Subscription request failed
    SubscriptionFailed(String),
    /// Authentication failed for authenticated channel
    AuthenticationFailed,
    /// WebSocket connection was closed
    ConnectionClosed,
    /// Operation timed out
    Timeout,
    /// The peer did not acknowledge a WebSocket heartbeat before its deadline.
    HeartbeatTimeout,
    /// The non-blocking parser handoff exhausted its frame or wire-byte budget.
    ParserQueueFull {
        queued_frames: usize,
        queued_bytes: usize,
        frame_bytes: usize,
        max_frames: usize,
        max_bytes: usize,
    },
    /// The dedicated parser thread exited unexpectedly (for example, a parser panicked).
    ParserWorkerFailed,
    /// Accepted frames could not be drained within the configured deadline.
    ParserDrainTimeout,
    /// Received an invalid or unexpected message
    InvalidMessage(String),
}

impl fmt::Display for WsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connection(e) => write!(f, "WebSocket connection error: {e}"),
            Self::MessageParse(e) => write!(f, "Failed to parse WebSocket message: {e}"),
            Self::SubscriptionLagged { missed } => write!(
                f,
                "WebSocket subscription lost {missed} messages; fresh state required"
            ),
            Self::SubscriptionFailed(reason) => write!(f, "Subscription failed: {reason}"),
            Self::AuthenticationFailed => write!(f, "WebSocket authentication failed"),
            Self::ConnectionClosed => write!(f, "WebSocket connection closed"),
            Self::Timeout => write!(f, "WebSocket operation timed out"),
            Self::HeartbeatTimeout => {
                write!(f, "WebSocket heartbeat timeout: no matching PONG received")
            }
            Self::ParserQueueFull {
                queued_frames,
                queued_bytes,
                frame_bytes,
                max_frames,
                max_bytes,
            } => {
                write!(
                    f,
                    "WebSocket parser queue full: frames={queued_frames}/{max_frames}, bytes={queued_bytes}/{max_bytes}, incoming_bytes={frame_bytes}; data may be missing"
                )
            }
            Self::ParserWorkerFailed => {
                write!(f, "WebSocket parser worker failed; data may be missing")
            }
            Self::ParserDrainTimeout => {
                write!(f, "WebSocket parser drain timed out; data may be missing")
            }
            Self::InvalidMessage(msg) => write!(f, "Invalid WebSocket message: {msg}"),
        }
    }
}

impl StdError for WsError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Connection(e) => Some(e),
            Self::MessageParse(e) => Some(e),
            _ => None,
        }
    }
}

// Integration with main Error type
impl From<WsError> for crate::error::Error {
    fn from(e: WsError) -> Self {
        crate::error::Error::with_source(crate::error::Kind::WebSocket, e)
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for crate::error::Error {
    fn from(e: tokio_tungstenite::tungstenite::Error) -> Self {
        crate::error::Error::with_source(crate::error::Kind::WebSocket, WsError::Connection(e))
    }
}
