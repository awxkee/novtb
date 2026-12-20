//! Tests that need more than one thread. They do nothing on targets that
//! cannot start one (wasm without thread support).

use novtb::{ParallelZonedIterator, TbSliceMut, ThreadPool};
use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

/// Whether this target can start threads. On wasm no stable `cfg` tells:
/// `target_feature = "atomics"` is only visible on nightly. CI sets
/// `NOVTB_EXPECT_THREADS` where a "no" would mean the tests check nothing.
fn threads_available() -> bool {
    let available = match std::thread::Builder::new().spawn(|| {}) {
        Ok(thread) => thread.join().is_ok(),
        Err(error) if error.kind() == std::io::ErrorKind::Unsupported => false,
        // Out of memory or threads, say. That is not "no threads here".
        Err(error) => panic!("cannot tell whether threads work: {error}"),
    };
    assert!(
        available || std::env::var_os("NOVTB_EXPECT_THREADS").is_none(),
        "this target was expected to have threads"
    );
    available
}

/// Fails instead of hanging the whole test run.
fn within(seconds: u64, f: impl FnOnce() + Send + 'static) {
    let (done, wait) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        f();
        let _ = done.send(());
    });
    wait.recv_timeout(Duration::from_secs(seconds))
        .expect("timed out or panicked");
}

#[test]
fn uneven_work_is_taken_over_by_other_threads() {
    if !threads_available() {
        return;
    }
    // The first chunks are slow. With fixed zones one thread would own all of
    // them; here the other lanes must end up running some.
    let pool = ThreadPool::new(4);
    let seen = Mutex::new(HashSet::new());
    let mut data = [0u8; 64];
    data.tb_par_chunks_mut(1)
        .for_each_enumerated(&pool, |i, _| {
            if i < 16 {
                std::thread::sleep(Duration::from_millis(5));
                seen.lock().unwrap().insert(std::thread::current().id());
            }
        });
    assert!(seen.lock().unwrap().len() > 1);
}

#[test]
fn concurrent_callers_share_workers() {
    if !threads_available() {
        return;
    }
    std::thread::scope(|s| {
        for t in 0..8u64 {
            s.spawn(move || {
                let pool = ThreadPool::shared(4);
                for round in 0..200u64 {
                    let mut data = vec![0u64; 257];
                    data.tb_par_chunks_mut(4)
                        .for_each_enumerated(&pool, |i, chunk| {
                            chunk.iter_mut().for_each(|v| *v = t + round + i as u64);
                        });
                    for (i, chunk) in data.chunks(4).enumerate() {
                        assert!(chunk.iter().all(|&v| v == t + round + i as u64));
                    }
                }
            });
        }
    });
}

#[test]
fn small_pools_on_different_threads_each_get_their_worker() {
    if !threads_available() {
        return;
    }
    // Four two-thread calls at once; every lane waits for all eight.
    within(20, || {
        let gate = std::sync::Barrier::new(8);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    ThreadPool::shared(2).parallel_for(|_| {
                        gate.wait();
                    })
                });
            }
        });
    });
}

#[test]
fn nested_parallel_for_lanes_can_wait_for_each_other() {
    if !threads_available() {
        return;
    }
    within(20, || {
        let outer_gate = std::sync::Barrier::new(2);
        let inner_gate = std::sync::Barrier::new(8);
        ThreadPool::shared(2).parallel_for(|index| {
            if index == 0 {
                ThreadPool::shared(8).parallel_for(|_| {
                    inner_gate.wait();
                });
            }
            outer_gate.wait();
        });
    });
}
