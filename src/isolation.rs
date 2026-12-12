//! The callback can borrow the caller's session. Cancellation drops its
//! future on the same runtime. A blocking callback needs process isolation.

use std::{
    future::poll_fn,
    panic::AssertUnwindSafe,
    pin::pin,
    task::Poll,
    time::{Duration, Instant},
};

use futures_timer::Delay;
use futures_util::FutureExt;

use crate::ExecutionError;

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Isolation {
    pub catch_panics: bool,
    pub timeout: Option<Duration>,
}

impl Isolation {
    pub async fn run<R>(
        self,
        task: impl Future<Output = Result<R, ExecutionError>>,
    ) -> Result<R, ExecutionError> {
        let guarded = async {
            let Some(limit) = self.timeout else {
                return task.await;
            };
            let start = Instant::now();
            let mut delay = Delay::new(limit);
            let mut task = pin!(task);
            let expired = || {
                Poll::Ready(Err(ExecutionError::timeout(format!(
                    "callback exceeded {limit:?}"
                ))))
            };
            poll_fn(|cx| {
                // A busy executor can wake after both setup and the timer are ready.
                if delay.poll_unpin(cx).is_ready() || start.elapsed() >= limit {
                    return expired();
                }
                let result = task.as_mut().poll(cx);
                // A synchronous callback can overrun the limit in one poll.
                if start.elapsed() >= limit {
                    expired()
                } else {
                    result
                }
            })
            .await
        };
        if !self.catch_panics {
            return guarded.await;
        }
        AssertUnwindSafe(guarded)
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| {
                let message = payload
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| payload.downcast_ref::<&str>().copied())
                    .unwrap_or("non-string panic");
                Err(ExecutionError::engine(format!("panic: {message}")))
            })
    }
}
