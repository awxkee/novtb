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
//! thread and the rest are offered to worker threads.
//!
//! Workers are a process-wide set of threads, pinned round-robin to a core
//! where the target has core affinity. They start on demand, are reused by
//! every [`ThreadPool`] and exit after a few seconds of idling. Chunk and
//! range callers can take back lanes that no worker has started. Explicit
//! `parallel_for` calls dispatch every non-caller lane to a worker.
//!
//! Where threads cannot be spawned (wasm without thread support), every
//! lane runs on the calling thread, in order.
//!
//! [`ThreadPool`]: crate::ThreadPool

/// Lane callback, called once with every index in `0..lanes`.
pub(crate) type Lane<'a> = &'a (dyn Fn(usize) + Sync + 'a);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LaneMode {
    Shared,
    Dedicated,
}

mod imp {
    use super::{Lane, LaneMode};
    use std::any::Any;
    use std::cell::Cell;
    use std::collections::VecDeque;
    use std::io::ErrorKind;
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Condvar, Mutex, MutexGuard};
    use std::time::Duration;

    /// How long a worker stays parked without work before it exits.
    const IDLE_TIMEOUT: Duration = Duration::from_secs(5);

    thread_local! {
        /// Set while this thread runs a lane, on workers and callers alike.
        static IN_LANE: Cell<bool> = const { Cell::new(false) };
    }

    /// Set once the target turned out to have no threads to spawn.
    static NO_THREADS: AtomicBool = AtomicBool::new(false);

    static STATE: Mutex<State> = Mutex::new(State {
        queue: VecDeque::new(),
        workers: 0,
        busy: 0,
        idle: 0,
    });
    /// Signalled when lanes are queued; workers park here.
    static WORK: Condvar = Condvar::new();
    /// Signalled when a job's last lane finishes; callers park here.
    static DONE: Condvar = Condvar::new();

    struct State {
        queue: VecDeque<Task>,
        /// Live worker threads.
        workers: usize,
        /// Workers executing a task.
        busy: usize,
        /// Workers parked on `WORK`.
        idle: usize,
    }

    /// One `run_lanes` call. Lives on the caller's stack: the caller does not
    /// return or unwind before `remaining` reaches zero, and a lane never touches the
    /// job after its own decrement.
    struct Job {
        lane: *const (dyn Fn(usize) + Sync),
        remaining: AtomicUsize,
        panic: Mutex<Option<Box<dyn Any + Send>>>,
    }

    struct Task {
        job: *const Job,
        index: usize,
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
                let mut first = job.panic.lock().unwrap_or_else(|e| e.into_inner());
                if first.is_none() {
                    *first = Some(payload);
                } else {
                    drop(first);
                    discard(payload);
                }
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

    fn state() -> MutexGuard<'static, State> {
        // Nothing panics while holding the lock, lanes run outside of it.
        STATE.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Pins the calling worker to the next core of the ring.
    #[cfg(not(target_family = "wasm"))]
    fn pin_to_core() {
        use std::sync::OnceLock;
        static CORE_RING_INDEX: AtomicUsize = AtomicUsize::new(0);
        static CORES: OnceLock<Vec<core_affinity::CoreId>> = OnceLock::new();
        // Miri has no affinity syscalls.
        if cfg!(miri) {
            return;
        }
        let cores = CORES.get_or_init(|| core_affinity::get_core_ids().unwrap_or_default());
        if !cores.is_empty() {
            let offset = CORE_RING_INDEX.fetch_add(1, Ordering::Relaxed);
            core_affinity::set_for_current(cores[offset % cores.len()]);
        }
    }

    #[cfg(target_family = "wasm")]
    fn pin_to_core() {}

    fn worker_loop() {
        pin_to_core();
        let mut state = state();
        loop {
            if let Some(task) = state.queue.pop_front() {
                state.busy += 1;
                drop(state);
                task.run();
                state = self::state();
                state.busy -= 1;
                if task.finish() {
                    DONE.notify_all();
                }
                continue;
            }
            state.idle += 1;
            let (guard, timeout) = WORK
                .wait_timeout(state, IDLE_TIMEOUT)
                .unwrap_or_else(|e| e.into_inner());
            state = guard;
            state.idle -= 1;
            if timeout.timed_out() && state.queue.is_empty() {
                state.workers -= 1;
                return;
            }
        }
    }

    pub(crate) fn run_lanes(lanes: usize, mut mode: LaneMode, lane: Lane<'_>) {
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

        let mut state = state();
        // Reserve before starting workers or publishing pointers to `job`.
        state.queue.reserve(queued);
        let wake = queued.min(state.idle);
        // Explicit lanes can wait for one another. Ensure there are workers
        // for their tasks, including when earlier callbacks are still busy.
        // Nested chunk and range calls can share existing workers.
        if mode == LaneMode::Dedicated || !IN_LANE.get() {
            let needed = state.queue.len() + queued;
            while state.workers - state.busy < needed {
                match std::thread::Builder::new()
                    .name("novtb-worker".to_string())
                    .spawn(worker_loop)
                {
                    Ok(_) => state.workers += 1,
                    Err(error) if error.kind() == ErrorKind::Unsupported => {
                        // No threads here, now or later. The caller takes
                        // back every lane below and never waits.
                        NO_THREADS.store(true, Ordering::Relaxed);
                        mode = LaneMode::Shared;
                        break;
                    }
                    Err(error) if mode == LaneMode::Dedicated => {
                        drop(state);
                        panic!("failed to spawn novtb worker: {error}");
                    }
                    Err(_) => break,
                }
            }
        }
        // Queued last: from here on only the lanes themselves can panic,
        // and those are caught, so this call always waits for all of them.
        state
            .queue
            .extend((1..lanes).map(|index| Task { job: &job, index }));
        drop(state);
        for _ in 0..wake {
            WORK.notify_one();
        }

        let caller = Task {
            job: &job,
            index: 0,
        };
        caller.run();
        caller.finish();

        let mut state = self::state();
        while job.remaining.load(Ordering::Acquire) != 0 {
            if mode == LaneMode::Shared {
                let own = state.queue.iter().position(|t| std::ptr::eq(t.job, &job));
                if let Some(task) = own.and_then(|at| state.queue.remove(at)) {
                    drop(state);
                    task.run();
                    task.finish();
                    state = self::state();
                    continue;
                }
            }
            state = DONE.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        drop(state);

        let payload = job.panic.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(payload) = payload {
            resume_unwind(payload);
        }
    }
}

pub(crate) use imp::run_lanes;
