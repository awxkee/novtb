//! Panic propagation. Needs unwinding, which wasm targets build without.
#![cfg(panic = "unwind")]

use novtb::{ParallelZonedIterator, TbSliceMut, ThreadPool, parallel_range};
use std::panic::{AssertUnwindSafe, catch_unwind, panic_any};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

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
fn caller_lane_panic_waits_for_the_other_lanes() {
    let finished = AtomicUsize::new(0);
    let result = catch_unwind(AssertUnwindSafe(|| {
        ThreadPool::new(4).parallel_for(|i| {
            if i == 0 {
                panic!("caller lane");
            }
            std::thread::sleep(Duration::from_millis(50));
            finished.fetch_add(1, Ordering::Relaxed);
        });
    }));
    assert_eq!(
        result.unwrap_err().downcast_ref::<&str>(),
        Some(&"caller lane")
    );
    assert_eq!(finished.load(Ordering::Relaxed), 3);
}

#[test]
fn worker_lane_panic_keeps_its_payload() {
    let result = catch_unwind(|| {
        ThreadPool::new(4).parallel_for(|i| {
            if i == 3 {
                panic!("lane {i}");
            }
        });
    });
    assert_eq!(
        result.unwrap_err().downcast_ref::<String>().unwrap(),
        "lane 3"
    );
}

#[test]
fn nested_panic_reaches_the_outer_caller() {
    let pool = ThreadPool::new(4);
    let result = catch_unwind(AssertUnwindSafe(|| {
        parallel_range(&pool, 16, |outer| {
            parallel_range(&pool, 16, |inner| {
                if outer == 9 && inner == 5 {
                    panic_any(95u32);
                }
            });
        });
    }));
    assert_eq!(result.unwrap_err().downcast_ref::<u32>(), Some(&95));
}

#[test]
fn context_panic_is_propagated() {
    let pool = ThreadPool::new(4);
    let mut data = [0u8; 64];
    let result = catch_unwind(AssertUnwindSafe(|| {
        data.tb_par_chunks_mut(1).for_each_with_context(
            &pool,
            || -> u8 { panic!("no context") },
            |_, _| {},
        );
    }));
    assert_eq!(
        result.unwrap_err().downcast_ref::<&str>(),
        Some(&"no context")
    );
}

#[test]
fn payload_that_panics_on_drop_does_not_hang() {
    struct Bomb;
    impl Drop for Bomb {
        fn drop(&mut self) {
            if !std::thread::panicking() {
                panic!("payload drop");
            }
        }
    }
    within(20, || {
        for _ in 0..50 {
            let gate = std::sync::Barrier::new(2);
            let result = catch_unwind(AssertUnwindSafe(|| {
                ThreadPool::new(2).parallel_for(|_| {
                    gate.wait();
                    panic_any(Bomb);
                });
            }));
            // Both lanes panicked; the one payload that comes back is ours.
            std::mem::forget(result.unwrap_err());
        }
        let count = AtomicUsize::new(0);
        parallel_range(&ThreadPool::new(4), 100, |_| {
            count.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(count.load(Ordering::Relaxed), 100);
    });
}

#[test]
fn zip_panic_drops_every_item_once() {
    struct Counted<'a>(&'a AtomicUsize);
    impl Drop for Counted<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let drops = AtomicUsize::new(0);
    let pool = ThreadPool::new(4);
    let mut data = vec![0u8; 500];
    let items: Vec<_> = (0..500).map(|_| Counted(&drops)).collect();
    let result = catch_unwind(AssertUnwindSafe(|| {
        data.tb_par_chunks_exact_mut(1)
            .zip(items.into_iter())
            .for_each(&pool, |_| panic!("zip"));
    }));
    assert!(result.is_err());
    assert_eq!(drops.load(Ordering::Relaxed), 500);
}

#[test]
fn panic_is_propagated_and_pool_stays_usable() {
    let pool = ThreadPool::new(4);
    for _ in 0..20 {
        let mut data = vec![0u8; 400];
        let result = catch_unwind(AssertUnwindSafe(|| {
            data.tb_par_chunks_mut(1)
                .for_each_enumerated(&pool, |i, _| {
                    if i == 77 {
                        panic!("boom");
                    }
                });
        }));
        let payload = result.unwrap_err();
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"boom"));
    }
    let count = AtomicUsize::new(0);
    parallel_range(&pool, 1000, |_| {
        count.fetch_add(1, Ordering::Relaxed);
    });
    assert_eq!(count.load(Ordering::Relaxed), 1000);
}
