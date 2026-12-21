/*
 * // Copyright (c) Radzivon Bartoshyk 6/2025. All rights reserved.
 * //
 * // Redistribution and use in source and binary forms, with or without modification,
 * // are permitted provided that the following conditions are met:
 * //
 * // 1.  Redistributions of source code must retain the above copyright notice, this
 * // list of conditions and the following disclaimer.
 * //
 * // 2.  Redistributions in binary form must reproduce the above copyright notice,
 * // this list of conditions and the following disclaimer in the documentation
 * // and/or other materials provided with the distribution.
 * //
 * // 3.  Neither the name of the copyright holder nor the names of its
 * // contributors may be used to endorse or promote products derived from
 * // this software without specific prior written permission.
 * //
 * // THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * // AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * // IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * // DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
 * // FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * // DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
 * // SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
 * // CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
 * // OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * // OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

//! Where lanes run. Every parallel entry point hands the backend one
//! type-erased lane callback and a lane count; lane 0 runs on the calling
//! thread and the rest are offered to the worker threads of a [`Workers`].
//!
//! There are two kinds of [`Workers`]:
//!
//! - One per owning [`ThreadPool`]: up to a fixed number of threads, started
//!   as calls need them and kept until the pool is dropped.
//! - One for the whole process, behind [`ThreadPool::shared`]: threads start
//!   on demand, serve every shared pool and exit after a few seconds of
//!   idling.
//!
//! Chunk and range callers take back lanes that no worker has started, so
//! they never wait on a busy worker. `parallel_for` leaves every lane but
//! its own to workers when there are enough free ones, so that lanes may
//! wait for one another; otherwise it behaves like chunk and range callers.
//!
//! The process-wide set grows with what calls from outside ask for. Calls
//! made inside a lane stop adding to it at a limit, and their lanes keep no
//! more workers than that limit busy.
//!
//! Where threads cannot be spawned (wasm without thread support), every
//! lane runs on the calling thread, in order.
//!
//! [`ThreadPool`]: crate::ThreadPool
//! [`ThreadPool::shared`]: crate::ThreadPool::shared

use crate::pinning::{self, Pinning};
use std::any::Any;
use std::cell::Cell;
use std::collections::VecDeque;
use std::io::{self, ErrorKind};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;

/// Lane callback, called once with every index in `0..lanes`.
pub(crate) type Lane<'a> = &'a (dyn Fn(usize) + Sync + 'a);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LaneMode {
    /// The caller runs the lanes that no worker has started.
    Reclaimable,
    /// Every lane but the caller's goes to a worker, if enough are free.
    Dedicated,
}

/// How long a worker of the process-wide set stays parked before it exits.
const IDLE_TIMEOUT: Duration = Duration::from_secs(5);

thread_local! {
    /// Set while this thread runs a lane, on workers and callers alike.
    static IN_LANE: Cell<bool> = const { Cell::new(false) };
}

/// Set once the target turned out to have no threads to spawn.
static NO_THREADS: AtomicBool = AtomicBool::new(false);

/// The process-wide workers.
static SHARED: Workers = Workers::new(None);

/// Which workers a call uses.
#[derive(Clone, Copy)]
pub(crate) enum Pool<'a> {
    Shared,
    Owned(&'a Arc<Workers>),
}

/// What an owning pool was built with.
pub(crate) struct Fixed {
    /// Worker threads, the calling thread not included.
    pub(crate) threads: usize,
    pub(crate) pinning: Pinning,
    pub(crate) stack_size: Option<usize>,
}

/// A queue of lanes and the threads that run them.
pub(crate) struct Workers {
    state: Mutex<State>,
    /// Signalled when lanes are queued or on shutdown; workers park here.
    work: Condvar,
    /// Signalled when a job's last lane finishes; callers park here.
    done: Condvar,
    /// `None` for the process-wide set, which grows on demand.
    fixed: Option<Fixed>,
}

struct State {
    /// Lanes of calls that made sure of a free worker for each of them.
    /// Workers take these first, in order.
    owed: VecDeque<Task>,
    /// Lanes that nobody started a worker for; their callers run the ones
    /// no worker gets to.
    spare: VecDeque<Task>,
    /// Live worker threads, and those of an owning pool that the call they
    /// were reserved for is about to start.
    workers: usize,
    /// Workers executing a task.
    busy: usize,
    /// Workers executing a lane of a call that was made inside a lane.
    busy_nested: usize,
    /// Workers parked on `work`.
    idle: usize,
    /// Workers leave once the queue is empty.
    shutdown: bool,
    /// Threads of an owning pool, joined when it is dropped.
    handles: Vec<JoinHandle<()>>,
}

/// What [`Pool::provision`] settled for a call.
struct Provision {
    /// Whether the lanes go to the `owed` queue.
    owed: bool,
    /// Workers reserved in an owning pool, for the call to start with
    /// [`Workers::start`] once its lanes are queued.
    start: usize,
}

/// One `run_lanes` call. Lives on the caller's stack: the caller does not
/// return or unwind before `remaining` reaches zero, and a lane never touches
/// the job after its own decrement.
struct Job {
    lane: *const (dyn Fn(usize) + Sync),
    remaining: AtomicUsize,
    panic: Mutex<Option<Box<dyn Any + Send>>>,
}

impl Job {
    /// Keeps the first panic for the caller to re-raise. Does not unwind.
    fn fail(&self, payload: Box<dyn Any + Send>) {
        let mut first = self.panic.lock().unwrap_or_else(|e| e.into_inner());
        if first.is_none() {
            *first = Some(payload);
        } else {
            drop(first);
            discard(payload);
        }
    }
}

struct Task {
    job: *const Job,
    index: usize,
    /// Whether the call was made inside a lane.
    nested: bool,
}

// SAFETY: a task only reaches the `Sync` lane callback and the job's
// atomics/mutex, all of which outlive it (see `Job`).
unsafe impl Send for Task {}

impl Task {
    fn run(&self) {
        // SAFETY: the job is alive until its `remaining` hits zero, which
        // cannot happen before this task calls `finish`.
        let job = unsafe { &*self.job };
        let lane = unsafe { &*job.lane };
        let nested = IN_LANE.replace(true);
        let result = catch_unwind(AssertUnwindSafe(|| lane(self.index)));
        IN_LANE.set(nested);
        // Nothing may unwind between here and the decrement: the caller
        // would wait forever, or leave while workers still use the job.
        if let Err(payload) = result {
            job.fail(payload);
        }
    }

    /// Marks this lane finished and returns whether it was the last one.
    fn finish(self) -> bool {
        // SAFETY: the job is alive until this decrement. It must not be
        // accessed again after the decrement.
        unsafe { (*self.job).remaining.fetch_sub(1, Ordering::Release) == 1 }
    }
}

/// Drops a panic payload that is not going to be re-raised. A payload
/// may panic in its own destructor; that panic is dropped the same way.
fn discard(payload: Box<dyn Any + Send>) {
    if let Err(again) = catch_unwind(AssertUnwindSafe(move || drop(payload))) {
        std::mem::forget(again);
    }
}

/// How many workers of the process-wide set may be busy with lanes from
/// calls made inside a lane, and the size from which such calls stop adding
/// workers. Calls from outside are not limited: what they ask for is bounded
/// by their own thread counts.
fn nested_worker_limit() -> usize {
    static LIMIT: OnceLock<usize> = OnceLock::new();
    *LIMIT.get_or_init(|| pinning::allowed_parallelism().saturating_mul(4).max(64))
}

impl Pool<'_> {
    fn workers(&self) -> &Workers {
        match self {
            Pool::Shared => &SHARED,
            Pool::Owned(workers) => workers,
        }
    }

    /// Makes workers available for `queued` more lanes, as far as this kind
    /// of pool goes, and settles whether the caller may leave them all to
    /// workers. Fails when a call that is owed threads cannot have them.
    ///
    /// Workers of an owning pool are only reserved here. Starting them takes
    /// long enough that the first ones should find their lanes queued and
    /// the lock free.
    fn provision(
        &self,
        state: &mut State,
        queued: usize,
        mode: &mut LaneMode,
    ) -> io::Result<Provision> {
        let fixed = self.workers().fixed.as_ref();
        let nested = IN_LANE.get();
        // `owed` lanes are taken first and in order, so with a free worker
        // for each of them and each of these, every one gets a thread.
        let promised = state.owed.len() + queued;
        let (target, limit) = match fixed {
            // Up to the pool's size, and no more than there is work for.
            Some(fixed) => (promised + state.spare.len(), fixed.threads),
            // Nested chunk and range calls share the workers that exist.
            None if nested && *mode == LaneMode::Reclaimable => (0, 0),
            // Workers started for a nested `parallel_for` go on to run other
            // queued lanes, which may call `parallel_for` again, so without
            // a limit the set grows with every level of nesting.
            None if nested => (promised, nested_worker_limit()),
            // Every call from outside gets workers for its lanes, including
            // when earlier callbacks are still busy. Lanes left behind by
            // nested calls are not counted, or a small call would start the
            // workers that those calls were refused.
            None => (promised, usize::MAX),
        };
        let missing = target
            .saturating_sub(state.workers - state.busy)
            .min(limit.saturating_sub(state.workers));
        let mut start = 0;
        if fixed.is_some() {
            state.workers += missing;
            start = missing;
        } else {
            for _ in 0..missing {
                if let Err(error) = spawn_shared(state) {
                    if error.kind() == ErrorKind::Unsupported {
                        // No threads here, now or later.
                        NO_THREADS.store(true, Ordering::Relaxed);
                    } else if !nested && *mode == LaneMode::Dedicated {
                        return Err(error);
                    }
                    break;
                }
            }
        }
        // Short of a worker each, the caller has to be able to run its
        // lanes itself. So it does when the workers it would use are ones
        // that calls from outside started beyond the limit.
        let short = state.workers - state.busy < promised;
        let over = fixed.is_none() && nested && state.workers > nested_worker_limit();
        if short || over {
            *mode = LaneMode::Reclaimable;
        }
        Ok(Provision {
            owed: *mode == LaneMode::Dedicated || (fixed.is_none() && !nested),
            start,
        })
    }
}

fn builder() -> std::thread::Builder {
    std::thread::Builder::new().name("novtb-worker".to_string())
}

/// Starts one worker of the process-wide set.
fn spawn_shared(state: &mut State) -> io::Result<()> {
    // A thread starts with the affinity of the one that starts it, and
    // this one may be a worker pinned to a single core.
    let inherited = pinning::unpinned();
    let pinning = pinning::shared();
    builder().spawn(move || SHARED.work(pinning, inherited, Some(IDLE_TIMEOUT)))?;
    state.workers += 1;
    Ok(())
}

impl State {
    fn queue(&mut self, owed: bool) -> &mut VecDeque<Task> {
        if owed {
            &mut self.owed
        } else {
            &mut self.spare
        }
    }
}

impl Workers {
    pub(crate) const fn new(fixed: Option<Fixed>) -> Self {
        Self {
            state: Mutex::new(State {
                owed: VecDeque::new(),
                spare: VecDeque::new(),
                workers: 0,
                busy: 0,
                busy_nested: 0,
                idle: 0,
                shutdown: false,
                handles: Vec::new(),
            }),
            work: Condvar::new(),
            done: Condvar::new(),
            fixed,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // Nothing panics while holding the lock, lanes run outside of it.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Starts `count` workers that [`Pool::provision`] reserved in an owning
    /// pool. Those that the system refuses are given up, and the next call
    /// tries again; until then callers see to their lanes, see
    /// [`Workers::short`].
    ///
    /// Does not unwind, since the caller's lanes are queued by now. Returns
    /// the panic of [`std::thread::Builder::spawn`], which it does for some
    /// stack sizes.
    fn start(self: &Arc<Self>, count: usize) -> Option<Box<dyn Any + Send>> {
        let fixed = self.fixed.as_ref().expect("an owning pool is fixed");
        // See `spawn_shared`.
        let inherited = pinning::unpinned();
        let mut handles = Vec::with_capacity(count);
        let mut panic = None;
        for _ in 0..count {
            let (workers, inherited) = (Arc::clone(self), inherited.clone());
            let pinning = fixed.pinning;
            let spawned = catch_unwind(AssertUnwindSafe(|| {
                let builder = match fixed.stack_size {
                    Some(size) => builder().stack_size(size),
                    None => builder(),
                };
                builder.spawn(move || workers.work(pinning, inherited, None))
            }));
            match spawned {
                Ok(Ok(handle)) => {
                    handles.push(handle);
                    continue;
                }
                Ok(Err(error)) => {
                    if error.kind() == ErrorKind::Unsupported {
                        // No threads here, now or later.
                        NO_THREADS.store(true, Ordering::Relaxed);
                    }
                }
                Err(payload) => panic = Some(payload),
            }
            break;
        }
        let failed = count - handles.len();
        let mut state = self.state();
        state.workers -= failed;
        state.handles.append(&mut handles);
        drop(state);
        if failed != 0 {
            // Other callers may have counted on these workers.
            self.done.notify_all();
        }
        panic
    }

    /// Whether an owning pool has fewer free workers than `owed` lanes.
    /// Calls check for that before they use the queue and workers empty it
    /// first, so it only happens when reserved workers did not start. The
    /// lanes might wait forever then, unless their callers run them.
    fn short(&self, state: &State) -> bool {
        self.fixed.is_some() && state.workers - state.busy < state.owed.len()
    }

    /// Body of a worker thread.
    fn work(&self, pinning: Pinning, inherited: pinning::Unpinned, idle_timeout: Option<Duration>) {
        pinning::apply(pinning, inherited);
        // Lanes of nested calls keep only so many workers of the
        // process-wide set busy. The rest stay free for calls from outside,
        // which would otherwise start a new worker every time.
        let nested_limit = match self.fixed {
            Some(_) => usize::MAX,
            None => nested_worker_limit(),
        };
        let mut state = self.state();
        loop {
            let mut task = state.owed.pop_front();
            if task.is_none() && state.busy_nested < nested_limit {
                task = state.spare.pop_front();
            }
            if let Some(task) = task {
                state.busy += 1;
                state.busy_nested += task.nested as usize;
                drop(state);
                task.run();
                state = self.state();
                state.busy -= 1;
                state.busy_nested -= task.nested as usize;
                if task.finish() {
                    self.done.notify_all();
                }
                continue;
            }
            if state.shutdown {
                state.workers -= 1;
                return;
            }
            state.idle += 1;
            let timed_out;
            (state, timed_out) = match idle_timeout {
                Some(timeout) => {
                    let (state, result) = self
                        .work
                        .wait_timeout(state, timeout)
                        .unwrap_or_else(|e| e.into_inner());
                    (state, result.timed_out())
                }
                None => (
                    self.work.wait(state).unwrap_or_else(|e| e.into_inner()),
                    false,
                ),
            };
            state.idle -= 1;
            let nothing_to_take = state.owed.is_empty()
                && (state.spare.is_empty() || state.busy_nested >= nested_limit);
            if timed_out && nothing_to_take {
                state.workers -= 1;
                return;
            }
        }
    }

    /// Stops and joins the threads of an owning pool. No call is running:
    /// calls borrow the pool.
    pub(crate) fn shut_down(&self) {
        let handles = {
            let mut state = self.state();
            state.shutdown = true;
            std::mem::take(&mut state.handles)
        };
        self.work.notify_all();
        for handle in handles {
            // Workers do not panic: lanes run under `catch_unwind`.
            let _ = handle.join();
        }
    }
}

pub(crate) fn run_lanes(pool: Pool<'_>, lanes: usize, mut mode: LaneMode, lane: Lane<'_>) {
    if lanes <= 1 || NO_THREADS.load(Ordering::Relaxed) {
        (0..lanes.max(1)).for_each(lane);
        return;
    }
    // SAFETY: only erases the borrow's lifetime. Every lane has finished
    // before this function returns or unwinds, so the callback and its
    // captures outlive all uses.
    let lane = unsafe {
        std::mem::transmute::<*const (dyn Fn(usize) + Sync + '_), *const (dyn Fn(usize) + Sync)>(
            lane,
        )
    };
    let job = Job {
        lane,
        remaining: AtomicUsize::new(lanes),
        panic: Mutex::new(None),
    };
    let queued = lanes - 1;
    let workers = pool.workers();

    let mut state = workers.state();
    // Reserve before starting workers or publishing pointers to `job`.
    state.owed.reserve(queued);
    state.spare.reserve(queued);
    let wake = queued.min(state.idle);
    let Provision { owed, start } = match pool.provision(&mut state, queued, &mut mode) {
        Ok(provision) => provision,
        Err(error) => {
            drop(state);
            panic!("failed to spawn novtb worker: {error}");
        }
    };
    // Queued last: from here on only the lanes themselves can panic,
    // and those are caught, so this call always waits for all of them.
    let nested = IN_LANE.get();
    state.queue(owed).extend((1..lanes).map(|index| Task {
        job: &job,
        index,
        nested,
    }));
    drop(state);
    for _ in 0..wake {
        workers.work.notify_one();
    }
    if let (Pool::Owned(workers), 1..) = (pool, start) {
        if let Some(payload) = workers.start(start) {
            job.fail(payload);
        }
    }

    let caller = Task {
        job: &job,
        index: 0,
        nested,
    };
    caller.run();
    caller.finish();

    let mut state = workers.state();
    while job.remaining.load(Ordering::Acquire) != 0 {
        if mode == LaneMode::Reclaimable || workers.short(&state) {
            let queue = state.queue(owed);
            let own = queue.iter().position(|t| std::ptr::eq(t.job, &job));
            if let Some(task) = own.and_then(|at| queue.remove(at)) {
                drop(state);
                task.run();
                task.finish();
                state = workers.state();
                continue;
            }
        }
        state = workers.done.wait(state).unwrap_or_else(|e| e.into_inner());
    }
    drop(state);

    let payload = job.panic.lock().unwrap_or_else(|e| e.into_inner()).take();
    if let Some(payload) = payload {
        resume_unwind(payload);
    }
}
