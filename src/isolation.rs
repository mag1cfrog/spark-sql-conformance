//! The callback can borrow the caller's session. Cancellation drops its
//! future on the same runtime. A blocking callback needs process isolation.

use std::{
    panic::AssertUnwindSafe,
    pin::pin,
    time::{Duration, Instant},
};

use futures_timer::Delay;
use futures_util::{
    FutureExt,
    future::{Either, select},
};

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
            let elapsed = || ExecutionError::timeout(format!("callback exceeded {limit:?}"));
            if limit.is_zero() {
                return Err(elapsed());
            }
            match select(pin!(task), Delay::new(limit)).await {
                Either::Left((value, _)) if start.elapsed() < limit => value,
                _ => Err(elapsed()),
            }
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
