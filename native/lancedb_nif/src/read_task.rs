//! Bounded one-shot reads that yield BEAM schedulers and cancel on caller death.
use crate::error::Failure;
use crate::execution::{Deadline, Permit};
use crate::reply::Reply;
use crate::resources::{atoms, RUNTIME};
use futures::FutureExt;
use rustler::{Atom, Encoder, Env, LocalPid, Monitor, ResourceArc, Term};
use std::future::Future;
use std::panic::{AssertUnwindSafe, RefUnwindSafe, UnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::watch;

struct ReadTask {
    cancel: watch::Sender<()>,
    cancelled: Arc<AtomicBool>,
}

impl RefUnwindSafe for ReadTask {}
impl UnwindSafe for ReadTask {}

#[rustler::resource_impl]
impl rustler::Resource for ReadTask {
    fn down(&self, _env: Env<'_>, _pid: LocalPid, _monitor: Monitor) {
        self.cancelled.store(true, Ordering::Release);
        self.cancel.send_replace(());
    }
}

pub(crate) struct ReadGuard {
    cancelled: Arc<AtomicBool>,
    deadline: Deadline,
}

impl ReadGuard {
    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn check(&self) -> Result<(), Failure> {
        if self.is_cancelled() {
            return Err(Failure::new("execution", "Read caller terminated"));
        }
        self.deadline.check()
    }
}

pub(crate) fn spawn<T: Encoder + Send + 'static>(
    env: Env<'_>,
    reference: Term<'_>,
    deadline: Deadline,
    operation: impl Future<Output = Result<T, Failure>> + Send + 'static,
) -> Result<Atom, Failure> {
    spawn_with(env, reference, deadline, operation, |env, value, guard| {
        guard.check()?;
        Ok(value.encode(env))
    })
}

pub(crate) fn spawn_with<T, E>(
    env: Env<'_>,
    reference: Term<'_>,
    deadline: Deadline,
    operation: impl Future<Output = Result<T, Failure>> + Send + 'static,
    encode: E,
) -> Result<Atom, Failure>
where
    T: Send + 'static,
    E: for<'a> FnOnce(Env<'a>, T, &ReadGuard) -> Result<Term<'a>, Failure> + Send + 'static,
{
    // Admit before spawning, so the runtime never accumulates queued readers.
    let permit = Permit::read()?;
    let (cancel, cancelled_rx) = watch::channel(());
    let cancelled = Arc::new(AtomicBool::new(false));
    let task = ResourceArc::new(ReadTask {
        cancel,
        cancelled: cancelled.clone(),
    });
    let monitor = task
        .monitor(Some(env), &env.pid())
        .ok_or("Could not monitor read caller")?;
    let mut reply = Reply::new(env, reference);
    let guard = ReadGuard {
        cancelled,
        deadline,
    };
    RUNTIME.spawn(async move {
        let result = run(cancelled_rx, deadline, operation).await;
        // Keep the admission permit and caller monitor active through reply encoding,
        // then drop both before delivering the already-encoded message to the caller.
        let saved = if guard.is_cancelled() {
            drop(result);
            None
        } else {
            let guard_ref = &guard;
            Some(reply.encode_with(move |env| {
                let encoded = std::panic::catch_unwind(AssertUnwindSafe(move || {
                    let value = result?;
                    guard_ref.check()?;
                    encode(env, value, guard_ref)
                }))
                .unwrap_or_else(|_| {
                    Err(Failure::new("execution", "Native reply encoding panicked"))
                });
                encoded.encode(env)
            }))
        };
        let deliver = saved.filter(|_| !guard.is_cancelled());
        drop(permit);
        task.demonitor(None, &monitor);
        drop(task);
        if let Some(saved) = deliver {
            let _ = reply.deliver(saved);
        }
    });
    Ok(atoms::ok())
}

async fn run<T>(
    mut cancelled: watch::Receiver<()>,
    deadline: Deadline,
    operation: impl Future<Output = Result<T, Failure>>,
) -> Result<T, Failure> {
    AssertUnwindSafe(async {
        tokio::select! {
            biased;
            _ = cancelled.changed() => Err(Failure::new("execution", "Read caller terminated")),
            result = deadline.run(operation) => result,
        }
    })
    .catch_unwind()
    .await
    .unwrap_or_else(|_| Err(Failure::new("execution", "Native read task panicked")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::ExecutionOptions;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct DropGuard<'a>(&'a AtomicBool);
    impl Drop for DropGuard<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn cancellation_and_timeout_drop_pending_work() {
        RUNTIME.block_on(async {
            for timeout in [false, true] {
                let dropped = AtomicBool::new(false);
                let guard = DropGuard(&dropped);
                let (cancel, cancelled) = watch::channel(());
                if !timeout {
                    cancel.send_replace(());
                }
                let deadline = ExecutionOptions {
                    timeout_ms: timeout.then_some(5),
                }
                .deadline_for("Table open");
                let result: Result<(), Failure> = run(cancelled, deadline, async move {
                    let _guard = guard;
                    std::future::pending().await
                })
                .await;
                assert_eq!(
                    result.unwrap_err().kind,
                    if timeout { "timeout" } else { "execution" }
                );
                assert!(dropped.load(Ordering::SeqCst));
            }
        });
    }

    #[test]
    fn panics_become_errors_and_successes_pass_through() {
        RUNTIME.block_on(async {
            let (_cancel, cancelled) = watch::channel(());
            let deadline = ExecutionOptions { timeout_ms: None }.deadline_for("Connection");
            assert_eq!(
                run(cancelled.clone(), deadline, async { Ok(42) }).await,
                Ok(42)
            );
            let result: Result<(), Failure> =
                run(cancelled, deadline, async { panic!("read panic") }).await;
            assert_eq!(result.unwrap_err().kind, "execution");
        });
    }

    #[test]
    fn read_guard_enforces_cancellation_and_deadline_during_encoding() {
        let cancelled = Arc::new(AtomicBool::new(false));
        let guard = ReadGuard {
            cancelled: cancelled.clone(),
            deadline: ExecutionOptions { timeout_ms: None }.deadline_for("Query"),
        };
        assert!(guard.check().is_ok());
        cancelled.store(true, Ordering::Release);
        assert_eq!(guard.check().unwrap_err().kind, "execution");

        let expired = ReadGuard {
            cancelled: Arc::new(AtomicBool::new(false)),
            deadline: ExecutionOptions {
                timeout_ms: Some(1),
            }
            .deadline_for("Query"),
        };
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert_eq!(expired.check().unwrap_err().kind, "timeout");
    }
}
