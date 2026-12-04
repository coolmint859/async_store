use core::fmt;
use std::{cell::Cell, fmt::{Debug, Display}, marker::PhantomData, sync::mpsc::Sender, time::{Duration, Instant}};

use futures_util::FutureExt;
use tokio::{runtime::Handle, task::JoinHandle};

use crate::{TaskConfig, resource::ResourceState};

/// Describes the TTL policy for resources stored in a `ResourceHandler`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HoldPolicy {
    /// Resource persists in a `ResourceHandler` unless manually removed
    Indefinite,
    /// Resource is kept available for the provided duration since last accessed.
    WithDuration(Duration),
}

/// Specifies whether a `Task` is io-bound (Non-Blocking) or cpu-bound (Blocking)
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum TaskType {
    CpuBound,
    IoBound
}

/// An error that occurred while running a task
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum TaskError<E> {
    /// Worker thread timed out before task completed
    ThreadTimeout,
    /// Worker thread panicked while executing.
    ThreadPanic,
    /// Error result was returned after running the task
    TaskInternal(E)
}

impl<E: Send + Debug + Display> std::error::Error for TaskError<E> {}
impl<E: Display> Display for TaskError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TaskError::ThreadTimeout => write!(f, "Worker thread lost or stalled execution."),
            TaskError::ThreadPanic => write!(f, "Worker thread panicked during execution"),
            TaskError::TaskInternal(err) => write!(f, "{}", err),
        }
    }
}

/// Constructs a resource that will be stored in a `ResourceHandler` after being run on a `tokio` thread. 
/// 
/// The resource is created from the result of a `Future` which returns a `Result<R, E>`, where `R` is the resource type and `E` is the error type.
#[derive(Debug)]
pub struct Task<F, R, E> {
    pub fut: F,
    pub ty: TaskType,
    pub rsc_config: TaskConfig,
    _rsc: PhantomData<(R, E)>,
}

impl<F, R, E> Task<F, R, E>
where
    F: Future<Output = Result<R, E>> + Send + 'static,
    R: Send + Debug + 'static,
    E: Send + Debug + Display + Clone + 'static
{
    /// Create a io-bound `Task` (i.e non-blocking). These run on `tokio`'s core thread pool.
    /// 
    /// * `rsc_config` - A `TaskConfig` determining the configuration for the stored resource.
    /// * `fut` A `Future` which resolves with a `Result<R, E>`
    pub fn io_bound(rsc_config: TaskConfig, fut: F) -> Self {
        Self {
            fut,
            ty: TaskType::IoBound,
            rsc_config,
            _rsc: PhantomData,
        }
    }

    /// Create a cpu-bound `Task` (i.e. blocking). These run on `tokio`'s blocking thread pool.
    ///
    /// * `rsc_config` - A `TaskConfig` determining the configuration for the stored resource.
    /// * `fut` A `Future` which resolves with a `Result<R, E>`
    pub fn cpu_bound(rsc_config: TaskConfig, fut: F) -> Self {
        Self {
            fut,
            ty: TaskType::CpuBound,
            rsc_config,
            _rsc: PhantomData,
        }
    }

    /// Runs this `Task` on a `tokio` thread and sends the result through `tx`. Consumes `self`
    /// 
    /// Returns the handle to the `tokio` thread used to run the `Task`.
    pub(crate) fn run<K: Send + 'static>(
        self, 
        key: K,
        request_count: u32, 
        tx: Sender<(K, u32, ResourceState<R, E>)>
    ) -> JoinHandle<()> 
    {
        match self.ty {
            TaskType::IoBound => {
                tokio::task::spawn(async move {
                    let result = std::panic::AssertUnwindSafe(self.fut)
                        .catch_unwind().await;
                    
                    let state =  match result {
                        Ok(task_result) => Self::result_to_state(task_result),
                        Err(_) => ResourceState::Failed {
                            err: TaskError::ThreadPanic,
                            failed_at: Instant::now()
                        }
                    };

                    let _ = tx.send((key, request_count, state));
                })
            },
            TaskType::CpuBound => {
                let handle = Handle::current();

                tokio::task::spawn_blocking(move || {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        handle.block_on(self.fut)
                    }));

                    let state = match result {
                        Ok(task_result) => Self::result_to_state(task_result),
                        Err(_) => ResourceState::Failed { 
                            err: TaskError::ThreadPanic, 
                            failed_at: Instant::now()
                        }
                    };
                    
                    let _ = tx.send((key, request_count, state));
                })
            }
        }
    }

    /// Converts the result of a `Task` into a `ResourceState`.
    fn result_to_state(result: Result<R, E>) -> ResourceState<R, E> {
        match result {
            Ok(rsc) => ResourceState::Ready {
                rsc,
                accessed: Cell::new(Instant::now())
            },
            Err(e) => ResourceState::Failed {
                err: TaskError::TaskInternal(e),
                failed_at: Instant::now()
            }
        }
    }
}