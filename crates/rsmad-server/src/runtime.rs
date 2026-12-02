//! Runs the [`Leader`] on tokio (spec 03 §3).
//!
//! A [`LeaderHandle`] shares one [`Leader`] between the tasks that use it:
//!
//! - the FSM hook reports commits with [`LeaderHandle::with`];
//! - scheduler workers wait for work with [`LeaderHandle::dequeue`], then
//!   ack or nack through [`LeaderHandle::with`];
//! - the Raft writer waits for writes with [`LeaderHandle::next_outbox`];
//! - [`run`] follows leadership changes and, while leading, runs the
//!   broker's timers.
//!
//! The leader sits behind a plain mutex that is never held across an
//! `.await`. Every change through [`LeaderHandle::with`] wakes the tasks
//! that wait on the leader, which then look again.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rsmad_core::{Clock, Sleep, Supervisor};
use rsmad_state::StateReader;
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;

use crate::{Delivery, Leader, Outbox};

/// A shared [`Leader`]. Cheap to clone. See the module docs.
#[derive(Debug, Clone)]
pub struct LeaderHandle {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    leader: Mutex<Leader>,
    clock: Arc<dyn Clock>,
    changed: Notify,
}

impl LeaderHandle {
    /// Shares `leader`, whose broker uses `clock`.
    #[must_use]
    pub fn new(leader: Leader, clock: Arc<dyn Clock>) -> Self {
        Self {
            inner: Arc::new(Inner {
                leader: Mutex::new(leader),
                clock,
                changed: Notify::new(),
            }),
        }
    }

    /// Runs `f` on the leader, then wakes the tasks waiting on it.
    pub fn with<R>(&self, f: impl FnOnce(&mut Leader) -> R) -> R {
        let r = f(&mut self.lock());
        self.inner.changed.notify_waiters();
        r
    }

    /// Reads the leader without waking anyone.
    pub fn read<R>(&self, f: impl FnOnce(&Leader) -> R) -> R {
        f(&self.lock())
    }

    fn lock(&self) -> MutexGuard<'_, Leader> {
        self.inner
            .leader
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits up to `timeout` for an evaluation of one of the `schedulers`
    /// types and delivers it. Returns `None` on timeout; while not leading,
    /// nothing is delivered.
    pub async fn dequeue(&self, schedulers: &[&str], timeout: Duration) -> Option<Delivery> {
        let clock = Arc::clone(&self.inner.clock);
        let deadline = clock.monotonic().saturating_add(timeout);
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            // Registered before looking, so no change is missed.
            notified.as_mut().enable();
            // Only a delivery wakes the others (the timer has a new nack
            // deadline). Waking on a miss would also fire this worker's own
            // registered wait, and it would spin without yielding.
            let delivery = self.lock().broker_mut().dequeue(schedulers);
            if delivery.is_some() {
                self.inner.changed.notify_waiters();
                return delivery;
            }
            let left = deadline.saturating_sub(clock.monotonic());
            if left.is_zero() {
                return None;
            }
            tokio::select! {
                () = notified => {}
                () = clock.sleep(left) => {}
            }
        }
    }

    /// Waits until the leader has Raft writes and takes them.
    pub async fn next_outbox(&self) -> Outbox {
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let outbox = self.read_outbox();
            if !outbox.is_empty() {
                return outbox;
            }
            notified.await;
        }
    }

    /// Takes the outbox without waking anyone: taking writes changes
    /// nothing a waiting task looks for.
    fn read_outbox(&self) -> Outbox {
        self.lock().take_outbox()
    }

    /// Runs the broker's timers until `term` is cancelled.
    async fn run_timers(self, term: CancellationToken) {
        let clock = Arc::clone(&self.inner.clock);
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let sleep: Sleep = match self.read(|l| l.broker().next_deadline()) {
                Some(due) => clock.sleep(due.saturating_sub(clock.monotonic())),
                None => Box::pin(std::future::pending()),
            };
            tokio::select! {
                () = term.cancelled() => return,
                // A change may have moved the next deadline.
                () = notified => {}
                () = sleep => self.with(|l| l.broker_mut().tick()),
            }
        }
    }
}

/// Follows `leadership` until `supervisor` shuts down.
///
/// On gaining leadership, the leader is established from the latest state in
/// `reader` and the broker's timers start. The snapshot is taken under the
/// leader's lock: a commit reported before that is in the snapshot, and one
/// reported after it is routed; one in both is routed once more, which the
/// broker and the tracker ignore. On losing leadership, or on shutdown, the
/// timers stop and the leader is revoked.
pub async fn run(
    handle: LeaderHandle,
    reader: StateReader,
    mut leadership: watch::Receiver<bool>,
    supervisor: Supervisor,
) {
    let stop = supervisor.token();
    let mut term: Option<(CancellationToken, tokio::task::JoinHandle<()>)> = None;
    loop {
        let leading = *leadership.borrow_and_update();
        if leading && term.is_none() {
            handle.with(|l| l.establish(&reader.snapshot()));
            let token = stop.child_token();
            let timers = supervisor.spawn(|_| handle.clone().run_timers(token.clone()));
            term = Some((token, timers));
        } else if !leading && let Some(t) = term.take() {
            end_term(&handle, t).await;
        }
        tokio::select! {
            changed = leadership.changed() => if changed.is_err() { break },
            () = stop.cancelled() => break,
        }
    }
    if let Some(t) = term.take() {
        end_term(&handle, t).await;
    }
}

async fn end_term(
    handle: &LeaderHandle,
    (token, timers): (CancellationToken, tokio::task::JoinHandle<()>),
) {
    token.cancel();
    // The timer task only ends by cancellation; a panic in it is already
    // reported by the runtime.
    let _ = timers.await;
    handle.with(Leader::revoke);
}
