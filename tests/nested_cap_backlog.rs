//! Alone in its binary: counts the worker threads shared by the process.

use novtb::{ParallelZonedIterator, TbSliceMut, ThreadPool, parallel_range};
use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[test]
fn small_calls_do_not_add_workers_for_a_nested_backlog() {
    // The workload of `nested_cap.rs` leaves many lanes queued that no
    // worker was started for. Meanwhile other threads make small calls.
    const CALLERS: usize = 4;
    // Needs threads to call from. See `tests/threads.rs`.
    match std::thread::Builder::new().spawn(|| {}) {
        Ok(thread) => thread.join().unwrap(),
        Err(error) if error.kind() == std::io::ErrorKind::Unsupported => {
            assert!(std::env::var_os("NOVTB_EXPECT_THREADS").is_none());
            return;
        }
        Err(error) => panic!("cannot tell whether threads work: {error}"),
    }
    let seen = Mutex::new(HashSet::new());
    let done = AtomicBool::new(false);
    let note = || {
        seen.lock().unwrap().insert(std::thread::current().id());
    };
    std::thread::scope(|s| {
        for _ in 0..CALLERS {
            s.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    ThreadPool::shared(2).parallel_for(|_| note());
                    let mut data = [0u8; 2];
                    data.tb_par_chunks_mut(1)
                        .for_each(&ThreadPool::shared(2), |_| note());
                }
            });
        }
        let pool = ThreadPool::shared(8);
        parallel_range(&pool, 16, |_| {
            let mut chunks = [0u8; 16];
            chunks.tb_par_chunks_mut(1).for_each(&pool, |_| {
                pool.parallel_for(|_| {
                    note();
                    std::thread::sleep(Duration::from_millis(1));
                });
            });
        });
        done.store(true, Ordering::Relaxed);
    });

    // Workers: the limit for nested calls, the other 15 lanes of the
    // range, and for each caller its second lane and one more that was free
    // when it asked. Then this thread and the callers.
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let limit = (cores * 4).max(64) + 15 + 2 * CALLERS + 1 + CALLERS;
    let threads = seen.lock().unwrap().len();
    assert!(threads <= limit, "{threads} threads ran, limit is {limit}");
}
