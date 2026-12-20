//! Alone in its binary: counts the worker threads shared by the process.

use novtb::{ParallelZonedIterator, TbSliceMut, ThreadPool, parallel_range};
use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[test]
fn nested_parallel_for_stops_adding_workers() {
    // `parallel_for` inside a chunk loop inside a range. Every `parallel_for`
    // may ask for its own workers, and the workers it gets go on to run more
    // chunks, which call `parallel_for` again.
    let pool = ThreadPool::shared(8);
    let seen = Mutex::new(HashSet::new());
    let calls = AtomicUsize::new(0);
    parallel_range(&pool, 16, |_| {
        let mut chunks = [0u8; 16];
        chunks.tb_par_chunks_mut(1).for_each(&pool, |_| {
            pool.parallel_for(|_| {
                seen.lock().unwrap().insert(std::thread::current().id());
                calls.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(1));
            });
        });
    });
    assert_eq!(calls.load(Ordering::Relaxed), 16 * 16 * 8);

    // The limit for calls made from inside the pool, plus this thread.
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let limit = (cores * 4).max(64) + 1;
    let threads = seen.lock().unwrap().len();
    assert!(threads <= limit, "{threads} threads ran, limit is {limit}");
}
