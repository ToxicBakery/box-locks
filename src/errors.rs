//! Error types and exit codes for boxq.

use std::fmt;

pub const EX_USAGE: i32 = 64;
pub const EX_REFUSED: i32 = 75;
pub const EX_HARDLIMIT: i32 = 76;
pub const EX_CANCELLED: i32 = 77;

/// Error with a CLI exit code and a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoxError {
    pub code: i32,
    pub message: String,
}

impl BoxError {
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn usage(message: impl Into<String>) -> Self {
        Self::new(EX_USAGE, message)
    }

    pub fn refused(message: impl Into<String>) -> Self {
        Self::new(EX_REFUSED, message)
    }

    pub fn hardlimit(message: impl Into<String>) -> Self {
        Self::new(EX_HARDLIMIT, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(EX_CANCELLED, message)
    }
}

impl fmt::Display for BoxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for BoxError {}

pub type BoxResult<T> = Result<T, BoxError>;
