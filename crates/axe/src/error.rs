use std::io;

/// Errors carry the category a caller branches on; the message is for humans.
/// New categories may be added, so a match needs a fallback arm.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    PermissionDenied(String),
    #[error("{0}")]
    FailedPrecondition(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    ResourceExhausted(String),
    /// The name belongs to a running process. A kind of conflict.
    #[error("{0}")]
    NameInUse(String),
    /// The request id was used for a spawn with a different command or
    /// options. A kind of conflict.
    #[error("{0}")]
    RequestIdConflict(String),
    /// The process a request id started was forgotten, so its outcome is
    /// gone. A kind of failed precondition.
    #[error("{0}")]
    RequestExpired(String),
    /// Running processes hold the whole output budget or every process
    /// slot. A kind of resource exhaustion.
    #[error("{0}")]
    BudgetExhausted(String),
    /// The process has exited, so it takes no more input or resizes. A
    /// kind of failed precondition.
    #[error("{0}")]
    ProcessExited(String),
    /// A requested limit is above what is allowed. A kind of invalid
    /// argument.
    #[error("{0}")]
    LimitExceeded(String),
    /// Processes are frozen, so none may start until they are thawed. A
    /// kind of failed precondition.
    #[error("{0}")]
    Frozen(String),
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: io::Error,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn io(context: impl Into<String>, source: io::Error) -> Self {
        Error::Io { context: context.into(), source }
    }
}

pub(crate) trait IoContext<T> {
    fn context(self, context: impl FnOnce() -> String) -> Result<T>;
}

impl<T> IoContext<T> for io::Result<T> {
    fn context(self, context: impl FnOnce() -> String) -> Result<T> {
        self.map_err(|e| Error::io(context(), e))
    }
}

impl<T> IoContext<T> for rustix::io::Result<T> {
    fn context(self, context: impl FnOnce() -> String) -> Result<T> {
        self.map_err(|e| Error::io(context(), e.into()))
    }
}
