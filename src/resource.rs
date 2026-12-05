use std::{cell::Cell, hash::Hash, time::{Duration, Instant}};

use crate::task::{HoldPolicy, TaskError};

use tokio::task::JoinHandle;

/// The duration failed resources are kept in memory before being removed from a `ResourceHandler`.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum FailedTimeout {
    /// The default failed timeout for the `ResourceHandler` will be used.
    Default,
    /// Resources in the `Failed` state will be kept in memory for the specified duration before being removed from the `ResourceHandler`. 
    /// 
    /// This overrides the `ResourceHandler`'s default failed timeout.
    WithDuration(Duration),
    /// Resources in the `Failed` state will be kept in memory indefinitely until manually removed.
    None,
    /// Resources in the `Failed` state will be removed from the `ResourceHandler` immediately after being marked as failed.
    Immediate,
}

/// The maximum retry limit for a resource's `Task`.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum MaxRetries {
    /// The default maximum retry limit for the `ResourceHandler` will be used.
    Default,
    /// Resources in the `Failed` state may be retried up to the specified number of times before being removed from the `ResourceHandler`.
    WithCount(u32),
    /// Resources in the `Failed` state may be retried indefinitely.
    None
}

/// Configuration for how a `Task` and resource should be handled by a `ResourceHandler`.
/// 
/// The default configuration is `HoldPolicy::Indefinite` for `hold_policy`, `Default` for `thread_timeout` and `failed_timeout`, and `None` for `max_retries`.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub struct TaskConfig {
    /// The hold policy of a resource (how long it should be kept in memory). Default is `HoldPolicy::Indefinite`.
    pub hold_policy: HoldPolicy,
    /// The time limit for how long a `Task` can be pending before marking the resource as failed.
    ///
    /// For *cpu-bound* tasks, this timeout may not immediately stop the thread, as the thread may be executing a blocking operation. 
    /// In this case, the request count is used to prevent the thread from overwriting a newer resource in the handler.
    /// 
    /// If `None`, the `ResourceHandler`'s default thread timeout will be used. If `Some(Duration)`, the provided duration will be used instead.
    pub thread_timeout: Option<Duration>,
    /// The time limit for how long a failed resource should be kept in memory before being removed. 
    /// 
    /// If `Default`, the `ResourceHandler`'s default failed timeout will be used.
    pub failed_timeout: FailedTimeout,
    /// The maximum retry limit a `Task` may have. 
    /// 
    /// If `Default`, the `ResourceHandler`'s maximum retry limit will be used.
    pub max_retries: MaxRetries,
}

impl TaskConfig {
    /// Create a `TaskConfig` with the specified hold policy. The other fields will be set to their default values.
    pub fn new(policy: HoldPolicy) -> Self {
        Self {
            hold_policy: policy,
            thread_timeout: None,
            failed_timeout: FailedTimeout::Default,
            max_retries: MaxRetries::Default
        }
    }

    /// Set the thread timeout for a `Task` created with this `TaskConfig`.
    pub fn with_thread_timeout(mut self, timeout: Duration) -> Self {
        self.thread_timeout = Some(timeout);
        self
    }

    /// Set the failed timeout for a `Task` created with this `TaskConfig`.
    pub fn with_failed_timeout(mut self, timeout: FailedTimeout) -> Self {
        self.failed_timeout = timeout;
        self
    }

    /// Set the maximum retry count for a `Task` created with this `TaskConfig`.
    pub fn with_max_retries(mut self, retries: MaxRetries) -> Self {
        self.max_retries = retries;
        self
    }
}

impl Default for TaskConfig {
    fn default() -> Self {
        Self::new(HoldPolicy::Indefinite)
    }
}

/// A stored resource
#[derive(Debug)]
pub(crate) struct Resource<R, E> {
    /// The current state of a resource
    pub(crate) state: ResourceState<R, E>,
    /// The number of times this resource has been requested (used for retry logic and generation tracking).
    pub(crate) request_count: u32,
    /// The time stamp for when the resource was requested.
    pub(crate) requested_at: Instant,
    /// Configuration for how this resource should be handled by a `ResourceHandler`.
    pub(crate) config: TaskConfig,
}

impl<R, E: Clone> Resource<R, E> {
    /// Returns a reference to the raw resource `R` if in the `Ready` state, else a `ResourceError`.
    /// 
    /// This marks the resource as accessed.
    pub fn get_with_result(&self) -> Result<&R, ResourceError> {
        match &self.state {
            ResourceState::Ready { rsc, accessed } => {
                accessed.set(Instant::now());
                Ok(&rsc)
            },
            ResourceState::Pending(..) => Err(ResourceError::Pending),
            ResourceState::Failed {..} => Err(ResourceError::Failed),
        }
    }

    /// Returns a reference to the raw resource `R` if in the `Ready` state, else a `ResourceError`.
    /// 
    /// Does not mark the resource as accessed.
    pub fn peek_with_result(&self) -> Result<&R, ResourceError> {
        match &self.state {
            ResourceState::Ready { rsc, .. } => Ok(&rsc),
            ResourceState::Pending(..) => Err(ResourceError::Pending),
            ResourceState::Failed {..} => Err(ResourceError::Failed),
        }
    }

    /// Returns a reference to the raw resource `R` if in the `Ready` state. Marks the resource as accessed.
    pub fn get(&self) -> Option<&R> {
        match &self.state {
            ResourceState::Ready{rsc, accessed} => {
                accessed.set(Instant::now());
                Some(&rsc)
            },
            _ => None
        }
    }

    /// Returns a reference to the raw resource `R` if in the `Ready` state. Does not mark the resource as accessed.
    pub fn peek(&self) -> Option<&R> {
        match &self.state {
            ResourceState::Ready{rsc, ..} => Some(&rsc),
            _ => None
        }
    }

    /// Returns the error type `E` if the resource is in the `Failed` state.
    pub fn get_error(&self) -> Option<&TaskError<E>> {
        match &self.state {
            ResourceState::Failed{err, ..} => Some(&err),
            _ => None
        }
    }

    /// Returns `true` if this resource is in the `Ready` state, `false` otherwise. Does not mark the resource as accessed.
    pub fn is_ready(&self) -> bool { 
        match &self.state {
            ResourceState::Ready{..} => true,
            _ => false
        }
    }

    /// Returns `true` if this resource is in the `Pending` state, `false` otherwise.
    pub fn is_pending(&self) -> bool { 
        match &self.state {
            ResourceState::Pending(_) => true,
            _ => false
        }
    }

    /// Returns `true` if this resource is in the `Failed` state, `false` otherwise.
    pub fn is_failed(&self) -> bool { 
        match &self.state {
            ResourceState::Failed{..} => true,
            _ => false
        }
    }

    /// Returns an `Instant` specifying the last time the resource was accessed if in the `Ready` state, else `None`.
    pub fn last_accessed(&self) -> Option<Instant> {
        match &self.state {
            ResourceState::Ready{ rsc: _, accessed} => Some(accessed.get()),
            _ => None
        }
    }

    /// Marks the resource as accessed if in the `Ready` state.
    pub fn mark_accessed(&self) {
        match &self.state {
            ResourceState::Ready{ rsc: _, accessed} => accessed.set(Instant::now()),
            _ => {}
        }
    }

    /// Takes ownership of `self` and returns `R` if in the `Ready` state, else `None`.
    pub(crate) fn take(self) -> Option<R> {
        self.state.take()
    }

    /// Returns `true` if this resource should be retained in a `ResourceHandler`, `false` otherwise.
    pub(crate) fn eval_state(&mut self, now: &Instant, thread_tmt: Duration, failed_tmt: FailedTimeout) -> bool {
        match &self.state {
            ResourceState::Ready{ rsc: _, accessed} => {
                !self.ready_expired(now, accessed.get())
            },
            ResourceState::Failed{ err: _, failed_at} => {
                !self.failed_expired(now, *failed_at, failed_tmt)
            },
            ResourceState::Pending(handle) => {
                if self.pending_timeout(now, thread_tmt) {
                    handle.abort();
                    self.state = ResourceState::Failed {
                        err: TaskError::ThreadTimeout, 
                        failed_at: *now
                    };
                }
                return true; // all pending resources are kept
            }
        }
    }

    /// Returns `true` if this resource is in the `Ready` state and has expired, `false` otherwise.
    fn ready_expired(&self, now: &Instant, accessed: Instant) -> bool {
        match self.config.hold_policy {
            HoldPolicy::Indefinite => false,
            HoldPolicy::WithDuration(duration) => {
                now.saturating_duration_since(accessed) > duration
            }
        }
    }

    /// Returns `true` if the resource's task is in the `Pending` state and has timed out, `false` otherwise.
    fn pending_timeout(&self, now: &Instant, thread_tmt: Duration) -> bool {
        let timeout = match self.config.thread_timeout {
            Some(duration) => duration,
            None => thread_tmt
        };

        now.saturating_duration_since(self.requested_at) > timeout
    }

    /// Returns `true` if the resource is in the `Failed` state and has expired, `false` otherwise.
    fn failed_expired(&self, now: &Instant, failed_at: Instant, failed_tmt: FailedTimeout) -> bool {
        let timeout = match self.config.failed_timeout {
            FailedTimeout::Default => match failed_tmt {
                FailedTimeout::Default | FailedTimeout::None => return false,
                FailedTimeout::WithDuration(duration) => duration,
                FailedTimeout::Immediate => return true
            },
            FailedTimeout::WithDuration(duration) => duration,
            FailedTimeout::None => return false,
            FailedTimeout::Immediate => return true
        };

        now.saturating_duration_since(failed_at) > timeout
    }
}

/// Represents the state of a resource after a call to sync() on a `ResourceHandler`.
/// 
/// You can use this to determine what to do with a resource after the handler determines completion or failure.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub enum SyncResult<K, E> {
    Ready(K),
    Failed(K, TaskError<E>)
}

/// Represents the state of a resource requested by the user of a handler instance.
#[derive(Debug)]
pub(crate) enum ResourceState<R, E> {
    /// Resource is pending. Contains the `JoinHandle<()>` of the resource's worker thread.
    Pending(JoinHandle<()>),
    /// Resource is ready. Contains the raw resource `R` and the last time it was accessed.
    Ready {
        rsc: R,
        accessed: Cell<Instant>
    },
    /// Resource has failed. Contains the error `TaskError<E>` and the time it was marked as failed.
    Failed {
        err: TaskError<E>,
        failed_at: Instant
    },
}

impl<R, E: Clone> ResourceState<R, E> {
    /// Takes ownership of `self` and returns `R` if in the `Ready` state, else `None`
    pub(crate) fn take(self) -> Option<R> {
        if let ResourceState::Ready{rsc, ..} = self { Some(rsc) } else { None }
    }

    /// Get this state as the publicly exposed `ResourceStatus` enum.
    pub(crate) fn as_status(&self) -> ResourceStatus {
        match self {
            ResourceState::Pending(_) => ResourceStatus::Pending,
            ResourceState::Ready{..} => ResourceStatus::Ready,
            ResourceState::Failed{..} => ResourceStatus::Failed
        }
    }

    /// Returns this state as a `SyncResult` if in the `Ready` or `Failed` state, `None` otherwise.
    pub fn as_sync_result<K: Clone>(&self, key: &K) -> Option<SyncResult<K, E>> {
        match self {
            ResourceState::Ready {..} => Some(SyncResult::Ready(key.clone())),
            ResourceState::Failed { err, failed_at: _ } => {
                Some(SyncResult::Failed(key.clone(), err.clone()))
            },
            ResourceState::Pending(_) => None
        }
    }
}

/// The current state of a resource.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum ResourceStatus {
    /// The resource is not yet ready and its task is still running.
    Pending,
    /// The resource is ready and can be accessed.
    Ready,
    /// The resource's task has failed
    Failed
}

/// Represents errors when querying for a resource stored in a `ResourceHandler`.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum ResourceError {
    /// Resource is pending completion.
    Pending,
    /// Resource failed to complete.
    Failed,
    /// Resource does not exist.
    Missing
}