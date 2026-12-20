//! Alone in its binary: counts the worker threads shared by the process,
//! which only the test of the shared pool may use.
use novtb::ThreadPool;
use std::collections::HashSet;
use std::sync::Mutex;

#[test]
fn back_to_back_calls_reuse_the_same_workers() {
    reuses_workers(ThreadPool::new(6));
}

#[test]
fn back_to_back_calls_on_a_shared_pool_reuse_the_same_workers() {
    reuses_workers(ThreadPool::shared(6));
}

fn reuses_workers(pool: ThreadPool) {
    let seen = Mutex::new(HashSet::new());
    for _ in 0..5000 {
        pool.parallel_for(|_| {
            seen.lock().unwrap().insert(std::thread::current().id());
        });
    }
    // The caller and at most five workers, however the calls are timed.
    let threads = seen.lock().unwrap().len();
    assert!(threads <= 6, "{threads} threads ran lanes");
}
