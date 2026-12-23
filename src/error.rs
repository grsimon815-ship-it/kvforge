use std::fmt;
use std::io;

/// Convenient result alias used across `kvforge`.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors produced by the storage engine.
#[derive(Debug)]
pub enum Error {
    /// Underlying filesystem or OS I/O error.
    Io(io::Error),
    /// On-disk corruption, checksum mismatch, or invalid format.
    Corruption(String),
    /// Invalid user argument or configuration option.
    InvalidInput(String),
}

impl Error {
    pub fn corruption(msg: impl Into<String>) -> Self {
        Self::Corruption(msg.into())
    }

    pub fn invalid_input(msg: impl Into<String>) -> Self {
        Self::InvalidInput(msg.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::Corruption(msg) => write!(f, "data corruption: {msg}"),
            Self::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Corruption(_) | Self::InvalidInput(_) => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}
