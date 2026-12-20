//! Exercises every entry point from a plain `wasm32-unknown-unknown` module,
//! with no WASI and no JS glue, the way a browser would load it:
//!
//! ```sh
//! cargo build --example wasm_smoke --target wasm32-unknown-unknown
//! node examples/wasm_smoke.mjs target/wasm32-unknown-unknown/debug/examples/wasm_smoke.wasm
//! ```
//!
//! `novtb_smoke` returns 0 when everything ran, or the number of the check
//! that failed. A panic traps the module.

use novtb::{
    ParallelZonedIterator, TbSliceMut, ThreadPool, parallel_range, parallel_range_with_context,
};
use std::sync::atomic::{AtomicUsize, Ordering};

fn run() -> u32 {
    let pool = ThreadPool::new(8);

    // Twice: the first call finds out whether threads can be spawned.
    for _ in 0..2 {
        let hits = AtomicUsize::new(0);
        pool.parallel_for(|index| {
            hits.fetch_add(index + 1, Ordering::Relaxed);
        });
        if hits.load(Ordering::Relaxed) != 36 {
            return 1;
        }
    }

    let mut rows = vec![0u32; 7 * 100 + 3];
    rows.tb_par_chunks_exact_mut(7)
        .for_each_enumerated(&pool, |y, row| row.fill(y as u32 + 1));
    if rows
        .chunks_exact(7)
        .enumerate()
        .any(|(y, row)| row != [y as u32 + 1; 7])
    {
        return 2;
    }

    rows.tb_par_chunks_mut(7).for_each_enumerated_with_context(
        &pool,
        || 1000u32,
        |y, base, row| row.fill(*base + y as u32),
    );
    if rows
        .chunks(7)
        .enumerate()
        .any(|(y, row)| row.iter().any(|&v| v != 1000 + y as u32))
    {
        return 3;
    }

    let source: Vec<u32> = (0..101).collect();
    rows.tb_par_chunks_mut(7)
        .zip(source.iter())
        .for_each(&pool, |(row, &value)| row.fill(value));
    if rows
        .chunks(7)
        .enumerate()
        .any(|(y, row)| row.iter().any(|&v| v != y as u32))
    {
        return 4;
    }

    let sum = AtomicUsize::new(0);
    parallel_range(&pool, 1000, |index| {
        sum.fetch_add(index, Ordering::Relaxed);
    });
    parallel_range_with_context(
        &pool,
        1000,
        || 1usize,
        |index, one| {
            sum.fetch_add(index + *one, Ordering::Relaxed);
        },
    );
    if sum.load(Ordering::Relaxed) != 999 * 1000 + 1000 {
        return 5;
    }

    // Nested calls.
    let nested = AtomicUsize::new(0);
    parallel_range(&pool, 4, |_| {
        pool.parallel_for(|_| {
            nested.fetch_add(1, Ordering::Relaxed);
        });
    });
    if nested.load(Ordering::Relaxed) != 32 {
        return 6;
    }
    0
}

#[unsafe(no_mangle)]
pub extern "C" fn novtb_smoke() -> u32 {
    run()
}

#[allow(dead_code)]
fn main() {
    assert_eq!(run(), 0);
}
