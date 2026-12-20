//! Alone in its binary: the worker threads are shared by the whole process.
use novtb::ThreadPool;
use std::collections::HashSet;
use std::sync::Mutex;

#[test]
fn back_to_back_calls_reuse_the_same_workers() {
    let pool = ThreadPool::new(6);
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
