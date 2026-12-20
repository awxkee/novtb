use novtb::{
    ChunksMut, ParallelZonedIterator, TbSliceMut, ThreadPool, parallel_range,
    parallel_range_with_context,
};
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn every_chunk_visited_once_with_its_index() {
    for threads in [1, 2, 3, 8, 33] {
        for chunks in [1usize, 2, 7, 64, 1000] {
            let pool = ThreadPool::new(threads);
            let mut data = vec![0u32; chunks * 3 + 2];
            data.tb_par_chunks_exact_mut(3)
                .for_each_enumerated(&pool, |i, chunk| {
                    assert_eq!(chunk.len(), 3);
                    chunk.iter_mut().for_each(|v| *v += i as u32 + 1);
                });
            for (i, chunk) in data.chunks_exact(3).enumerate() {
                assert_eq!(
                    chunk,
                    [i as u32 + 1; 3],
                    "threads={threads} chunks={chunks}"
                );
            }
            assert_eq!(data[chunks * 3..], [0, 0]);

            let mut data = vec![0u32; chunks * 3 + 2];
            data.tb_par_chunks_mut(3)
                .for_each_enumerated(&pool, |i, chunk| {
                    chunk.iter_mut().for_each(|v| *v += i as u32 + 1);
                });
            for (i, chunk) in data.chunks(3).enumerate() {
                assert!(chunk.iter().all(|&v| v == i as u32 + 1));
            }
        }
    }
}

#[test]
fn parallel_for_runs_every_index_once() {
    let caller = std::thread::current().id();
    for threads in [1, 2, 5, 16] {
        let hits: Vec<AtomicUsize> = (0..threads).map(|_| AtomicUsize::new(0)).collect();
        ThreadPool::new(threads).parallel_for(|i| {
            if i == 0 {
                assert_eq!(std::thread::current().id(), caller);
            }
            hits[i].fetch_add(1, Ordering::Relaxed);
        });
        assert!(hits.iter().all(|h| h.load(Ordering::Relaxed) == 1));
    }
}

#[test]
fn zip_uses_partial_chunks_and_iterators_with_unknown_lengths() {
    for threads in [1, 4] {
        let pool = ThreadPool::new(threads);
        let mut partial = [0; 5];
        partial
            .tb_par_chunks_mut(2)
            .zip((0..6).filter(|value| value % 2 == 1))
            .for_each(&pool, |(chunk, value)| chunk.fill(value));
        assert_eq!(partial, [1, 1, 3, 3, 5]);

        partial
            .tb_par_chunks_mut(2)
            .zip_exact(6..9)
            .for_each(&pool, |(chunk, value)| chunk.fill(value));
        assert_eq!(partial, [6, 6, 7, 7, 8]);

        let mut exact = [0; 5];
        exact
            .tb_par_chunks_exact_mut(2)
            .zip(std::iter::once(1).filter(|_| true))
            .for_each(&pool, |(chunk, value)| chunk.fill(value));
        assert_eq!(exact, [1, 1, 0, 0, 0]);
    }
}

#[test]
fn take_and_skip_counts_can_exceed_the_slice_length() {
    let mut data = [0; 5];
    assert_eq!(data.tb_par_chunks_mut(2).take(usize::MAX).len(), 3);
    assert!(data.tb_par_chunks_mut(2).skip(usize::MAX).is_empty());
    assert_eq!(data.tb_par_chunks_exact_mut(2).take(usize::MAX).len(), 2);
    assert!(data.tb_par_chunks_exact_mut(2).skip(usize::MAX).is_empty());
}

#[test]
fn range_covers_everything_and_contexts_are_per_thread() {
    let pool = ThreadPool::new(6);
    let hits: Vec<AtomicUsize> = (0..5000).map(|_| AtomicUsize::new(0)).collect();
    parallel_range(&pool, hits.len(), |i| {
        hits[i].fetch_add(1, Ordering::Relaxed);
    });
    assert!(hits.iter().all(|h| h.load(Ordering::Relaxed) == 1));

    let contexts = AtomicUsize::new(0);
    let total = AtomicUsize::new(0);
    parallel_range_with_context(
        &pool,
        5000,
        || {
            contexts.fetch_add(1, Ordering::Relaxed);
            0usize
        },
        |i, local| {
            *local += 1;
            total.fetch_add(i, Ordering::Relaxed);
        },
    );
    assert_eq!(total.load(Ordering::Relaxed), 5000 * 4999 / 2);
    assert!((1..=6).contains(&contexts.load(Ordering::Relaxed)));
}

#[test]
fn nested_calls_finish() {
    // Three levels deep, every inner `parallel_for` gets its own workers, so
    // the thread count grows with the cube of the pool size. Kept small:
    // on wasm each thread's stack comes out of a 1 GiB memory.
    let pool = ThreadPool::new(3);
    let total = AtomicUsize::new(0);
    parallel_range(&pool, 32, |_| {
        let mut inner = [0u8; 100];
        inner.tb_par_chunks_mut(1).for_each(&pool, |c| {
            c[0] = 1;
            pool.parallel_for(|_| {
                total.fetch_add(1, Ordering::Relaxed);
            });
        });
        assert!(inner.iter().all(|&v| v == 1));
    });
    assert_eq!(total.load(Ordering::Relaxed), 32 * 100 * 3);
}

#[test]
fn zipped_items_are_moved_out_exactly_once() {
    struct Counted<'a>(usize, &'a AtomicUsize);
    impl Drop for Counted<'_> {
        fn drop(&mut self) {
            self.1.fetch_add(1, Ordering::Relaxed);
        }
    }
    let drops = AtomicUsize::new(0);
    let pool = ThreadPool::new(5);
    let mut data = vec![0usize; 300 * 2];
    let items = (0..300).map(|i| Counted(i, &drops)).collect::<Vec<_>>();
    data.tb_par_chunks_exact_mut(2)
        .zip(items.into_iter())
        .for_each_enumerated(&pool, |i, (chunk, item)| {
            assert_eq!(i, item.0);
            chunk.fill(item.0 + 1);
        });
    assert_eq!(drops.load(Ordering::Relaxed), 300);
    for (i, chunk) in data.chunks(2).enumerate() {
        assert_eq!(chunk, [i + 1; 2]);
    }
}

#[test]
fn every_context_built_gets_work() {
    struct Context<'a>(usize, &'a AtomicUsize);
    impl Drop for Context<'_> {
        fn drop(&mut self) {
            if self.0 == 0 {
                self.1.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    let unused = AtomicUsize::new(0);
    let pool = ThreadPool::new(8);
    for _ in 0..500 {
        let mut data = [0u8; 16];
        data.tb_par_chunks_mut(1).for_each_with_context(
            &pool,
            || Context(0, &unused),
            |c, _| c.0 += 1,
        );
    }
    assert_eq!(unused.load(Ordering::Relaxed), 0);
}

#[test]
fn empty_slice_with_zero_chunk_size_is_a_no_op() {
    let pool = ThreadPool::new(4);
    let mut empty: [u8; 0] = [];
    ChunksMut::new(0, &mut empty).for_each(&pool, |_| unreachable!());
    ChunksMut::new(0, &mut empty)
        .zip(0..4)
        .for_each(&pool, |_| unreachable!());
    ChunksMut::new(0, &mut empty)
        .zip_exact(0..0)
        .for_each(&pool, |_| unreachable!());
}

/// Without threads every lane runs on the caller, one after the other.
#[cfg(target_family = "wasm")]
#[test]
fn without_threads_work_runs_in_order_on_the_caller() {
    use std::sync::Mutex;
    // No stable `cfg` tells whether a wasm target has threads.
    match std::thread::Builder::new().spawn(|| {}) {
        Err(error) if error.kind() == std::io::ErrorKind::Unsupported => {}
        Ok(_) => return,
        Err(error) => panic!("cannot tell whether threads work: {error}"),
    }
    let pool = ThreadPool::new(4);
    let order = Mutex::new(Vec::new());
    // Twice: the first call is the one that finds out there are no threads.
    for _ in 0..2 {
        pool.parallel_for(|index| order.lock().unwrap().push(index));
        assert_eq!(*order.lock().unwrap(), [0, 1, 2, 3]);
        order.lock().unwrap().clear();

        let mut data = [0u8; 40];
        data.tb_par_chunks_mut(4)
            .for_each_enumerated(&pool, |index, _| order.lock().unwrap().push(index));
        assert_eq!(*order.lock().unwrap(), (0..10).collect::<Vec<_>>());
        order.lock().unwrap().clear();
    }
}
