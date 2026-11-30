use thiserror::Error;

/// Comprehensive error types for CDC operations
#[derive(Error, Debug)]
pub enum CdcError {
    /// Replication error from pg_walstream library
    #[error("Replication error: {0}")]
    Replication(#[from] pg_walstream::ReplicationError),

    /// SQL Server connection errors  
    #[cfg(feature = "sqlserver")]
    #[error("SQL Server connection error: {0}")]
    SqlServer(#[from] tiberius::error::Error),

    /// MySQL connection errors
    #[cfg(feature = "mysql")]
    #[error("MySQL connection error: {0}")]
    MySQL(#[from] mysql_async::Error),

    /// SQLite connection errors
    #[cfg(feature = "sqlite")]
    #[error("SQLite connection error: {0}")]
    SQLite(#[from] sqlx::Error),

    /// Kafka producer errors
    #[cfg(feature = "kafka")]
    #[error("Kafka error: {0}")]
    Kafka(#[from] rdkafka::error::KafkaError),

    /// Configuration errors
    #[error("Configuration error: {0}")]
    Config(String),

    /// Replication slot errors
    #[error("Replication slot error: {0}")]
    ReplicationSlot(String),

    /// Publication errors
    #[error("Publication error: {0}")]
    Publication(String),

    /// Protocol parsing errors
    #[error("Protocol parsing error: {0}")]
    Protocol(String),

    /// Buffer operation errors
    #[error("Buffer error: {0}")]
    Buffer(String),

    /// Message processing errors
    #[error("Message processing error: {0}")]
    MessageProcessing(String),

    /// Serialization/deserialization errors
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// String conversion errors (from CString operations)
    #[error("String conversion error: {0}")]
    StringConversion(#[from] std::ffi::NulError),

    /// IO errors
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// Generic errors
    #[error("CDC error: {0}")]
    Generic(String),

    /// Timeout errors
    #[error("Operation timed out: {0}")]
    Timeout(String),

    /// Authentication errors
    #[error("Authentication failed: {0}")]
    Authentication(String),

    /// Unsupported operation errors
    #[error("Unsupported operation: {0}")]
    Unsupported(String),

    /// Connection errors that can be retried (transient)
    #[error("Transient connection error: {0}")]
    TransientConnection(String),

    /// Connection errors that should not be retried (permanent)
    #[error("Permanent connection error: {0}")]
    PermanentConnection(String),

    /// Replication connection errors  
    #[error("Replication connection error: {0}")]
    ReplicationConnection(String),

    /// Operation cancelled errors
    #[error("Operation was cancelled: {0}")]
    Cancelled(String),
}

impl CdcError {
    /// Create a new configuration error
    pub fn config<S: Into<String>>(msg: S) -> Self {
        CdcError::Config(msg.into())
    }

    /// Create a new replication slot error
    pub fn replication_slot<S: Into<String>>(msg: S) -> Self {
        CdcError::ReplicationSlot(msg.into())
    }

    /// Create a new publication error
    pub fn publication<S: Into<String>>(msg: S) -> Self {
        CdcError::Publication(msg.into())
    }

    /// Create a new protocol error
    pub fn protocol<S: Into<String>>(msg: S) -> Self {
        CdcError::Protocol(msg.into())
    }

    /// Create a new buffer error
    pub fn buffer<S: Into<String>>(msg: S) -> Self {
        CdcError::Buffer(msg.into())
    }

    /// Create a new connection error
    pub fn connection<S: Into<String>>(msg: S) -> Self {
        CdcError::Generic(format!("Connection error: {}", msg.into()))
    }

    /// Create a new message processing error
    pub fn message_processing<S: Into<String>>(msg: S) -> Self {
        CdcError::MessageProcessing(msg.into())
    }

    /// Create a new generic error
    pub fn generic<S: Into<String>>(msg: S) -> Self {
        CdcError::Generic(msg.into())
    }

    /// Create a new timeout error
    pub fn timeout<S: Into<String>>(msg: S) -> Self {
        CdcError::Timeout(msg.into())
    }

    /// Create a new authentication error
    pub fn authentication<S: Into<String>>(msg: S) -> Self {
        CdcError::Authentication(msg.into())
    }

    /// Create a new unsupported operation error
    pub fn unsupported<S: Into<String>>(msg: S) -> Self {
        CdcError::Unsupported(msg.into())
    }

    /// Create a new transient connection error (can be retried)
    pub fn transient_connection<S: Into<String>>(msg: S) -> Self {
        CdcError::TransientConnection(msg.into())
    }

    /// Create a new permanent connection error (should not be retried)
    pub fn permanent_connection<S: Into<String>>(msg: S) -> Self {
        CdcError::PermanentConnection(msg.into())
    }

    /// Create a new replication connection error
    pub fn replication_connection<S: Into<String>>(msg: S) -> Self {
        CdcError::ReplicationConnection(msg.into())
    }

    /// Create a new cancellation error
    pub fn cancelled<S: Into<String>>(msg: S) -> Self {
        CdcError::Cancelled(msg.into())
    }

    /// Check if the error is transient (can be retried)
    pub fn is_transient(&self) -> bool {
        matches!(
            self,
            CdcError::TransientConnection(_)
                | CdcError::Timeout(_)
                | CdcError::Io(_)
                | CdcError::ReplicationConnection(_)
        )
    }

    /// Check if the error is permanent (should not be retried)
    ///
    /// Deliberately narrow: an error that is not listed stays retryable, because a wrongly
    /// permanent error stops the replication while a wrongly retried one only waits.
    pub fn is_permanent(&self) -> bool {
        match self {
            CdcError::PermanentConnection(_)
            | CdcError::Authentication(_)
            | CdcError::Config(_)
            | CdcError::Unsupported(_) => true,
            // A message the producer or the broker refuses for its size or content is refused
            // again on every attempt.
            #[cfg(feature = "kafka")]
            CdcError::Kafka(rdkafka::error::KafkaError::MessageProduction(code)) => matches!(
                code,
                rdkafka::error::RDKafkaErrorCode::MessageSizeTooLarge
                    | rdkafka::error::RDKafkaErrorCode::InvalidMessageSize
                    | rdkafka::error::RDKafkaErrorCode::InvalidRecord
            ),
            _ => false,
        }
    }

    /// Check if the error is due to cancellation
    pub fn is_cancelled(&self) -> bool {
        matches!(self, CdcError::Cancelled(_))
    }
}

/// Result type for CDC operations
pub type Result<T> = std::result::Result<T, CdcError>;

#[cfg(all(test, feature = "kafka"))]
mod tests {
    use super::*;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};

    fn produce(code: RDKafkaErrorCode) -> CdcError {
        CdcError::Kafka(KafkaError::MessageProduction(code))
    }

    #[test]
    fn a_kafka_message_that_is_refused_for_its_size_or_content_is_permanent() {
        for code in [
            RDKafkaErrorCode::MessageSizeTooLarge,
            RDKafkaErrorCode::InvalidMessageSize,
            RDKafkaErrorCode::InvalidRecord,
        ] {
            let e = produce(code);
            assert!(e.is_permanent(), "{e}");
            assert!(!e.is_transient());
        }
    }

    #[test]
    fn other_kafka_errors_stay_retryable() {
        for code in [
            RDKafkaErrorCode::UnknownTopicOrPartition,
            RDKafkaErrorCode::QueueFull,
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::RequestTimedOut,
        ] {
            let e = produce(code);
            assert!(!e.is_permanent(), "{e}");
        }
        assert!(!CdcError::Kafka(KafkaError::Canceled).is_permanent());
    }
}
