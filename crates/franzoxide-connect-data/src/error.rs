use thiserror::Error;

/// Errors raised by the data model (mirrors `DataException`).
#[derive(Debug, Error, Clone, PartialEq)]
pub enum DataError {
    #[error("{0}")]
    Invalid(String),
    #[error("field `{0}` not found in schema")]
    UnknownField(String),
}

impl DataError {
    pub fn invalid(msg: impl Into<String>) -> Self {
        DataError::Invalid(msg.into())
    }
}
