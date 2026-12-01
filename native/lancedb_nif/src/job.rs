//! Shareable jobs outlive callers; admission remains held until native completion.
use crate::{
    error::Failure,
    execution::Permit,
    reply::Reply,
    resources::{atoms, RUNTIME},
};
use rustler::{Atom, Env, LocalPid, Monitor, ResourceArc, Term};
use std::{
    panic::{RefUnwindSafe, UnwindSafe},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

pub struct JobResource {
    job: Arc<lancedb::job::Job>,
    terminal: watch::Receiver<Option<Result<(), Failure>>>,
}
impl RefUnwindSafe for JobResource {}
impl UnwindSafe for JobResource {}
#[rustler::resource_impl]
impl rustler::Resource for JobResource {}
impl JobResource {
    pub(crate) fn new(job: lancedb::job::Job, permit: Permit) -> ResourceArc<Self> {
        let job = Arc::new(job);
        let waiting = job.clone();
        let (complete, terminal) = watch::channel(None);
        RUNTIME.spawn(async move {
            let outcome = waiting.wait().await.map_err(Failure::write_error);
            drop(permit);
            complete.send_replace(Some(outcome));
        });
        ResourceArc::new(Self { job, terminal })
    }
}

struct JobWaiter {
    cancel: watch::Sender<()>,
}
impl RefUnwindSafe for JobWaiter {}
impl UnwindSafe for JobWaiter {}
#[rustler::resource_impl]
impl rustler::Resource for JobWaiter {
    fn down(&self, _env: Env<'_>, _pid: LocalPid, _monitor: Monitor) {
        self.cancel.send_replace(());
    }
}

async fn wait_for_job(
    mut terminal: watch::Receiver<Option<Result<(), Failure>>>,
    timeout: Option<u64>,
    mut cancelled: watch::Receiver<()>,
) -> Option<Result<(), Failure>> {
    let wait = async {
        let result = terminal
            .wait_for(Option::is_some)
            .await
            .map_err(|_| Failure::new("execution", "Native job watcher terminated"))?;
        result.clone().unwrap()
    };
    let timed = async {
        match timeout {
            None => wait.await,
            Some(ms) => tokio::time::timeout(Duration::from_millis(ms), wait)
                .await
                .map_err(|_| {
                    Failure::new("timeout", "Job wait timed out; job continues running").waiting()
                })?,
        }
    };
    tokio::select! {
        biased;
        _ = cancelled.changed() => None,
        outcome = timed => Some(outcome),
    }
}

#[rustler::nif]
fn job_status(
    env: Env<'_>,
    job: ResourceArc<JobResource>,
    reference: Term<'_>,
) -> Result<Atom, Failure> {
    crate::request::settle(env, reference, async move {
        job.job.status().await.map_err(Failure::from_error)
    })
}
#[rustler::nif]
fn job_wait(
    env: Env<'_>,
    job: ResourceArc<JobResource>,
    timeout: Option<u64>,
    reference: Term<'_>,
) -> Result<Atom, Failure> {
    let (cancel, cancelled) = watch::channel(());
    let waiter = ResourceArc::new(JobWaiter { cancel });
    let monitor = waiter
        .monitor(Some(env), &env.pid())
        .ok_or("Could not monitor job waiter")?;
    let mut reply = Reply::new(env, reference);
    let terminal = job.terminal.clone();
    RUNTIME.spawn(async move {
        let outcome = wait_for_job(terminal, timeout, cancelled).await;
        waiter.demonitor(None, &monitor);
        drop(waiter);
        if let Some(outcome) = outcome {
            let _ = reply.send(outcome.map(|()| atoms::created()));
        }
    });
    Ok(atoms::ok())
}
#[rustler::nif]
fn job_cancel(
    env: Env<'_>,
    job: ResourceArc<JobResource>,
    reference: Term<'_>,
) -> Result<Atom, Failure> {
    crate::request::settle(env, reference, async move {
        job.job.cancel().await.map_err(Failure::from_error)?;
        Ok(atoms::ok())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct DropGuard(Arc<AtomicBool>);
    impl Drop for DropGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn caller_exit_releases_indefinite_job_waiter_without_completing_job() {
        RUNTIME.block_on(async {
            let (complete, terminal) = watch::channel::<Option<Result<(), Failure>>>(None);
            let (cancel, cancelled) = watch::channel(());
            let dropped = Arc::new(AtomicBool::new(false));
            let guard = DropGuard(dropped.clone());
            let waiter = RUNTIME.spawn(async move {
                let _guard = guard;
                wait_for_job(terminal.clone(), None, cancelled).await
            });
            tokio::task::yield_now().await;
            assert!(!dropped.load(Ordering::SeqCst));
            cancel.send_replace(());
            assert!(waiter.await.unwrap().is_none());
            assert!(dropped.load(Ordering::SeqCst));

            // The underlying job channel remains usable for subsequent waiters.
            let (_cancel2, cancelled2) = watch::channel(());
            complete.send_replace(Some(Ok(())));
            assert!(matches!(
                wait_for_job(complete.subscribe(), None, cancelled2).await,
                Some(Ok(()))
            ));
        });
    }

    #[test]
    fn wait_for_job_reports_timeout_and_failure() {
        RUNTIME.block_on(async {
            let (complete, terminal) = watch::channel::<Option<Result<(), Failure>>>(None);
            let (_cancel, cancelled) = watch::channel(());
            let timed_out = wait_for_job(terminal.clone(), Some(5), cancelled).await;
            assert!(matches!(timed_out, Some(Err(ref err)) if err.kind == "timeout"));

            let (_cancel2, cancelled2) = watch::channel(());
            complete.send_replace(Some(Err(Failure::new("execution", "boom"))));
            let failed = wait_for_job(terminal, None, cancelled2).await;
            assert!(matches!(failed, Some(Err(ref err)) if err.kind == "execution"));
        });
    }
}
