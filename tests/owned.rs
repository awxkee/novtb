//! Pools that own their worker threads.

use novtb::{
    ParallelZonedIterator, Pinning, TbSliceMut, ThreadPool, parallel_range,
    parallel_range_with_context,
};
use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread::ThreadId;
use std::time::Duration;

/// See `tests/threads.rs`.
fn threads_available() -> bool {
    let available = match std::thread::Builder::new().spawn(|| {}) {
        Ok(thread) => thread.join().is_ok(),
        Err(error) if error.kind() == std::io::ErrorKind::Unsupported => false,
        Err(error) => panic!("cannot tell whether threads work: {error}"),
    };
    assert!(
        available || std::env::var_os("NOVTB_EXPECT_THREADS").is_none(),
        "this target was expected to have threads"
    );
    available
}

/// Fails instead of hanging the whole test run, where there are threads to
/// watch it from.
fn within(seconds: u64, f: impl FnOnce() + Send + 'static) {
    if !threads_available() {
        return f();
    }
    let (done, wait) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        f();
        let _ = done.send(());
    });
    wait.recv_timeout(Duration::from_secs(seconds))
        .expect("timed out or panicked");
}

/// The threads that ran `pool.parallel_for` when every index waits for all
/// the others, which needs a thread per index.
fn threads_of(pool: &ThreadPool) -> HashSet<ThreadId> {
    let gate = Barrier::new(pool.thread_count());
    let seen = Mutex::new(HashSet::new());
    pool.parallel_for(|_| {
        gate.wait();
        seen.lock().unwrap().insert(std::thread::current().id());
    });
    seen.into_inner().unwrap()
}

#[test]
fn thread_counts() {
    assert_eq!(ThreadPool::new(0).thread_count(), 1);
    assert_eq!(ThreadPool::new(5).thread_count(), 5);
    assert_eq!(ThreadPool::shared(0).thread_count(), 1);
    assert_eq!(ThreadPool::shared(5).thread_count(), 5);
    assert_eq!(ThreadPool::builder().threads(3).build().thread_count(), 3);
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    assert_eq!(ThreadPool::builder().build().thread_count(), cores);
}

#[test]
fn a_pool_that_was_never_used_drops_cleanly() {
    drop(ThreadPool::new(64));
    drop(
        ThreadPool::builder()
            .threads(64)
            .stack_size(1 << 16)
            .build(),
    );
}

#[test]
fn the_same_threads_serve_every_call() {
    if !threads_available() {
        return;
    }
    within(30, || {
        let pool = ThreadPool::new(5);
        let first = threads_of(&pool);
        assert_eq!(first.len(), 5);
        for _ in 0..300 {
            assert_eq!(threads_of(&pool), first);
        }
        // Chunk and range calls use them too, and nothing else.
        let seen = Mutex::new(HashSet::new());
        let mut data = vec![0u8; 4096];
        for _ in 0..50 {
            data.tb_par_chunks_mut(8).for_each(&pool, |chunk| {
                chunk[0] = 1;
                seen.lock().unwrap().insert(std::thread::current().id());
            });
            parallel_range(&pool, 4096, |_| {
                seen.lock().unwrap().insert(std::thread::current().id());
            });
        }
        assert!(seen.into_inner().unwrap().is_subset(&first));
    });
}

#[test]
fn pools_do_not_share_threads() {
    if !threads_available() {
        return;
    }
    within(30, || {
        let (a, b) = (ThreadPool::new(3), ThreadPool::new(3));
        let (a, b) = (threads_of(&a), threads_of(&b));
        // Only the calling thread is in both.
        let both: Vec<_> = a.intersection(&b).collect();
        assert_eq!(both, [&std::thread::current().id()]);
    });
}

#[test]
fn dropping_the_pool_joins_its_threads() {
    if !threads_available() {
        return;
    }
    struct Exit(Arc<AtomicUsize>);
    impl Drop for Exit {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    thread_local! {
        static EXIT: std::cell::RefCell<Option<Exit>> = const { std::cell::RefCell::new(None) };
    }
    within(30, || {
        for _ in 0..20 {
            let exited = Arc::new(AtomicUsize::new(0));
            let pool = ThreadPool::new(4);
            let caller = std::thread::current().id();
            let gate = Barrier::new(4);
            pool.parallel_for(|_| {
                gate.wait();
                if std::thread::current().id() != caller {
                    EXIT.with(|exit| *exit.borrow_mut() = Some(Exit(exited.clone())));
                }
            });
            assert_eq!(exited.load(Ordering::SeqCst), 0);
            drop(pool);
            // Thread-locals are destroyed before a thread can be joined.
            assert_eq!(exited.load(Ordering::SeqCst), 3);
        }
    });
}

#[test]
fn a_new_pool_has_a_thread_for_every_index() {
    if !threads_available() {
        return;
    }
    within(60, || {
        for _ in 0..300 {
            assert_eq!(threads_of(&ThreadPool::new(6)).len(), 6);
        }
    });
}

#[test]
fn callers_do_the_work_when_threads_do_not_start() {
    within(60, || {
        // No system has room for this stack, so no worker ever starts.
        let pool = ThreadPool::builder()
            .threads(4)
            .stack_size(isize::MAX as usize & !0xffff)
            .build();
        let work = || {
            for _ in 0..200 {
                let ran = AtomicUsize::new(0);
                pool.parallel_for(|_| {
                    ran.fetch_add(1, Ordering::Relaxed);
                });
                assert_eq!(ran.into_inner(), 4);
                let sum = AtomicUsize::new(0);
                parallel_range(&pool, 100, |i| {
                    sum.fetch_add(i, Ordering::Relaxed);
                });
                assert_eq!(sum.into_inner(), 4950);
            }
        };
        work();
        if threads_available() {
            // Callers may count on workers that another one fails to start.
            std::thread::scope(|s| {
                for _ in 0..6 {
                    s.spawn(work);
                }
            });
        }
    });
}

#[test]
fn nested_calls_stay_on_the_pools_threads() {
    within(60, || {
        let pool = ThreadPool::new(4);
        let seen = Mutex::new(HashSet::new());
        let calls = AtomicUsize::new(0);
        parallel_range(&pool, 12, |_| {
            let mut chunks = [0u8; 12];
            chunks.tb_par_chunks_mut(1).for_each(&pool, |_| {
                pool.parallel_for(|_| {
                    seen.lock().unwrap().insert(std::thread::current().id());
                    calls.fetch_add(1, Ordering::Relaxed);
                });
            });
        });
        assert_eq!(calls.load(Ordering::Relaxed), 12 * 12 * 4);
        let threads = seen.into_inner().unwrap().len();
        assert!(threads <= 4, "{threads} threads ran");
    });
}

#[test]
fn one_pool_used_from_several_threads() {
    if !threads_available() {
        return;
    }
    within(60, || {
        let pool = ThreadPool::new(4);
        let seen = Mutex::new(HashSet::new());
        std::thread::scope(|s| {
            for t in 0..6u64 {
                let (pool, seen) = (&pool, &seen);
                s.spawn(move || {
                    for round in 0..200u64 {
                        let mut data = vec![0u64; 257];
                        data.tb_par_chunks_mut(4)
                            .for_each_enumerated(pool, |i, chunk| {
                                chunk.iter_mut().for_each(|v| *v = t + round + i as u64);
                                seen.lock().unwrap().insert(std::thread::current().id());
                            });
                        for (i, chunk) in data.chunks(4).enumerate() {
                            assert!(chunk.iter().all(|&v| v == t + round + i as u64));
                        }
                        // Runs every index, with or without free workers.
                        let ran = AtomicUsize::new(0);
                        pool.parallel_for(|_| {
                            ran.fetch_add(1, Ordering::Relaxed);
                        });
                        assert_eq!(ran.into_inner(), 4);
                    }
                });
            }
        });
        // Three workers and the six callers.
        let threads = seen.into_inner().unwrap().len();
        assert!(threads <= 9, "{threads} threads ran");
    });
}

#[test]
fn a_busy_pool_does_not_block_another_caller() {
    if !threads_available() {
        return;
    }
    // All of the pool is held up; a second caller does its work itself.
    within(30, || {
        let pool = ThreadPool::new(3);
        let held = Barrier::new(4);
        let release = Barrier::new(4);
        std::thread::scope(|s| {
            s.spawn(|| {
                pool.parallel_for(|_| {
                    held.wait();
                    release.wait();
                });
            });
            held.wait();
            let caller = std::thread::current().id();
            let sum = AtomicUsize::new(0);
            parallel_range(&pool, 1000, |i| {
                assert_eq!(std::thread::current().id(), caller);
                sum.fetch_add(i, Ordering::Relaxed);
            });
            assert_eq!(sum.into_inner(), 499_500);
            pool.parallel_for(|_| assert_eq!(std::thread::current().id(), caller));
            release.wait();
        });
    });
}

#[test]
fn builder_options() {
    within(30, || {
        fn depth(n: usize) -> usize {
            let pad = std::hint::black_box([n as u8; 1024]);
            if n == 0 {
                pad[0] as usize
            } else {
                1 + depth(n - 1) + pad[1] as usize - (n as u8) as usize
            }
        }
        let pool = ThreadPool::builder()
            .threads(3)
            .pinning(Pinning::None)
            .stack_size(16 << 20)
            .build();
        // About 4 MiB of stack on every thread but the caller's.
        let caller = std::thread::current().id();
        let ran = AtomicUsize::new(0);
        pool.parallel_for(|_| {
            if std::thread::current().id() != caller {
                assert_eq!(depth(3000), 3000);
            }
            ran.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(ran.into_inner(), 3);
        assert!(format!("{pool:?}").contains("threads: 3"));

        let pinned = ThreadPool::builder()
            .threads(4)
            .pinning(Pinning::Spread)
            .build();
        let contexts = AtomicUsize::new(0);
        let sum = AtomicUsize::new(0);
        parallel_range_with_context(
            &pinned,
            10_000,
            || contexts.fetch_add(1, Ordering::Relaxed),
            |i, _| {
                sum.fetch_add(i, Ordering::Relaxed);
            },
        );
        assert_eq!(sum.into_inner(), 49_995_000);
        assert!((1..=4).contains(&contexts.into_inner()));
    });
}

#[test]
fn a_pool_can_be_dropped_inside_another_pools_call() {
    within(30, || {
        let outer = ThreadPool::new(3);
        let total = AtomicUsize::new(0);
        outer.parallel_for(|_| {
            let inner = ThreadPool::new(3);
            inner.parallel_for(|_| {
                total.fetch_add(1, Ordering::Relaxed);
            });
        });
        assert_eq!(total.into_inner(), 9);
    });
}

#[test]
fn pools_work_in_a_thread_local_destructor() {
    if !threads_available() {
        return;
    }
    fn work() {
        for pool in [ThreadPool::new(3), ThreadPool::shared(3)] {
            let total = AtomicUsize::new(0);
            pool.parallel_for(|_| {
                total.fetch_add(1, Ordering::Relaxed);
            });
            parallel_range(&pool, 100, |_| {
                total.fetch_add(1, Ordering::Relaxed);
            });
            assert_eq!(total.into_inner(), 103);
        }
    }
    struct WorkOnExit(std::sync::mpsc::Sender<()>);
    impl Drop for WorkOnExit {
        fn drop(&mut self) {
            work();
            self.0.send(()).unwrap();
        }
    }
    thread_local! {
        static ON_EXIT: std::cell::RefCell<Option<WorkOnExit>> =
            const { std::cell::RefCell::new(None) };
    }
    // The order in which a thread's locals are destroyed is not ours to
    // pick, so the crate's own are first used before and after this one.
    within(30, || {
        for work_first in [false, true] {
            let (done, wait) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                if work_first {
                    work();
                }
                ON_EXIT.with(|slot| *slot.borrow_mut() = Some(WorkOnExit(done)));
                if !work_first {
                    work();
                }
            })
            .join()
            .unwrap();
            wait.recv().expect("the destructor did not finish");
        }
    });
}
