use std::error::Error as ErrorError;
#[derive(Clone, Debug, PartialEq, Eq)]
/// Invalid future composition requested by a Code workflow.
pub enum CombinatorError {
    /// No child futures were supplied to a combinator.
    EmptyCombinator,
    /// The nested future tree exceeds the supported depth.
    FutureDepthExceeded {
        /// Measured future tree depth.
        depth: usize,
        /// Maximum supported future tree depth.
        max: usize,
    },
    /// The requested success quorum is outside the child count.
    InvalidQuorum {
        /// Number of successful children requested.
        required: u32,
        /// Number of child futures available.
        children: usize,
    },
}

impl fmt::Display for CombinatorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyCombinator => formatter.write_str("empty_combinator"),
            Self::FutureDepthExceeded { depth, max } => {
                write!(formatter, "future_depth_exceeded depth {depth} max {max}")
            }
            Self::InvalidQuorum { required, children } => write!(
                formatter,
                "invalid_quorum required {required} children {children}"
            ),
        }
    }
}

impl ErrorError for CombinatorError {}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failure while invoking Code VM operations, resolving futures, or checking versions.
pub enum CodeError {
    /// A future composition could not be constructed.
    Combinator(CombinatorError),
    /// A durable future is pending, failed, or exceeded its deadline.
    Resolve(ResolveError),
    /// A replayed code version falls outside the currently supported range.
    VersionUnsupported {
        /// Identifier of the version marker.
        change_id: String,
        /// Version recorded in the workflow journal.
        journaled: u32,
        /// Lowest version supported by the current code.
        min_supported: u32,
        /// Highest version supported by the current code.
        max_supported: u32,
    },
    /// The underlying virtual machine returned an error.
    Vm(VmError),
}

impl fmt::Display for CodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Combinator(error) => error.fmt(formatter),
            Self::Resolve(error) => error.fmt(formatter),
            Self::VersionUnsupported { .. } => formatter.write_str("CODE_VERSION_UNSUPPORTED"),
            Self::Vm(error) => error.fmt(formatter),
        }
    }
}

impl ErrorError for CodeError {}

impl From<CombinatorError> for CodeError {
    fn from(error: CombinatorError) -> Self {
        Self::Combinator(error)
    }
}

impl From<VmError> for CodeError {
    fn from(error: VmError) -> Self {
        Self::Vm(error)
    }
}

impl From<ResolveError> for CodeError {
    fn from(error: ResolveError) -> Self {
        Self::Resolve(error)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// State encountered while resolving a durable Code future.
pub enum ResolveError {
    /// The future's deadline elapsed before completion.
    DeadlineExceeded,
    /// The future has not received all required notifications yet.
    Pending,
    /// The future completed with a workflow failure.
    Failed(Failure),
}

impl fmt::Display for ResolveError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DeadlineExceeded => formatter.write_str(DEADLINE_EXCEEDED),
            Self::Pending => formatter.write_str("future_pending"),
            Self::Failed(failure) => write!(formatter, "{}: <redacted>", failure.code),
        }
    }
}

impl ErrorError for ResolveError {}
