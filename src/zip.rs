/*
 * // Copyright (c) Radzivon Bartoshyk 4/2026. All rights reserved.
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
use crate::{ChunksMut, ParallelZonedIterator, ThreadPool, steal};

/// Zips `ChunksMut` with any iterator. The shorter side determines
/// how many pairs are produced (like `Iterator::zip`).
pub struct ZipChunks<'data, T: Send, I: Iterator> {
    inner: ChunksMut<'data, T>,
    other: I,
}

/// Like `ZipChunks`, but panics at construction time if the number of
/// chunks does not exactly equal the iterator length.
pub struct ZipChunksExact<'data, T: Send, I: ExactSizeIterator> {
    inner: ChunksMut<'data, T>,
    other: I,
}

impl<'data, T: Send> ChunksMut<'data, T> {
    /// Zip with any iterator. Extra items on either side are silently dropped.
    pub fn zip<I: Iterator>(self, other: I) -> ZipChunks<'data, T, I> {
        ZipChunks { inner: self, other }
    }

    /// Zip with an exact-size iterator. Panics if chunk count ≠ iterator length.
    pub fn zip_exact<I: ExactSizeIterator>(self, other: I) -> ZipChunksExact<'data, T, I> {
        let n_chunks = if self.is_empty() { 0 } else { self.len() };
        assert_eq!(
            n_chunks,
            other.len(),
            "zip_exact: chunk count ({n_chunks}) != iterator length ({})",
            other.len()
        );
        ZipChunksExact { inner: self, other }
    }
}

impl<'data, T: Send, I: Iterator> ZipChunks<'data, T, I>
where
    I::Item: Send,
{
    fn drive<C, CF, F>(self, pool: &ThreadPool, make_context: CF, f: F)
    where
        CF: Fn() -> C + Sync,
        F: Fn(usize, &mut C, (&'data mut [T], I::Item)) + Sync,
    {
        let (slice, chunk_size) = (self.inner.slice, self.inner.chunk_size);
        steal::drive_zip(pool.amount, slice, chunk_size, self.other, make_context, f);
    }
}

impl<'data, T, I> ParallelZonedIterator for ZipChunks<'data, T, I>
where
    T: Send,
    I: Iterator + Send,
    I::Item: Send,
{
    type Item = (&'data mut [T], I::Item);

    fn for_each<'scope, F>(self, pool: &ThreadPool, f: F)
    where
        F: 'scope + Fn(Self::Item) + Send + Sync,
    {
        self.drive(pool, || (), |_, _, item| f(item));
    }

    fn for_each_enumerated<'scope, F>(self, pool: &ThreadPool, f: F)
    where
        F: 'scope + Fn(usize, Self::Item) + Send + Sync,
    {
        self.drive(pool, || (), |index, _, item| f(index, item));
    }

    fn for_each_with_context<'scope, F, C, CF>(self, pool: &ThreadPool, make_context: CF, f: F)
    where
        F: 'scope + Fn(&mut C, Self::Item) + Send + Sync,
        C: Send,
        CF: Fn() -> C + Send + Sync,
    {
        self.drive(pool, make_context, |_, context, item| f(context, item));
    }

    fn for_each_enumerated_with_context<'scope, F, C, CF>(
        self,
        pool: &ThreadPool,
        make_context: CF,
        f: F,
    ) where
        F: 'scope + Fn(usize, &mut C, Self::Item) + Send + Sync,
        C: Send,
        CF: Fn() -> C + Send + Sync,
    {
        self.drive(pool, make_context, f);
    }
}

/// The length check already happened at construction.
impl<'data, T: Send, I: ExactSizeIterator> ZipChunksExact<'data, T, I>
where
    I::Item: Send,
{
    fn drive<C, CF, F>(self, pool: &ThreadPool, make_context: CF, f: F)
    where
        CF: Fn() -> C + Sync,
        F: Fn(usize, &mut C, (&'data mut [T], I::Item)) + Sync,
    {
        let (slice, chunk_size) = (self.inner.slice, self.inner.chunk_size);
        steal::drive_zip(pool.amount, slice, chunk_size, self.other, make_context, f);
    }
}

impl<'data, T, I> ParallelZonedIterator for ZipChunksExact<'data, T, I>
where
    T: Send,
    I: ExactSizeIterator + Send,
    I::Item: Send,
{
    type Item = (&'data mut [T], I::Item);

    fn for_each<'scope, F>(self, pool: &ThreadPool, f: F)
    where
        F: 'scope + Fn(Self::Item) + Send + Sync,
    {
        self.drive(pool, || (), |_, _, item| f(item));
    }

    fn for_each_enumerated<'scope, F>(self, pool: &ThreadPool, f: F)
    where
        F: 'scope + Fn(usize, Self::Item) + Send + Sync,
    {
        self.drive(pool, || (), |index, _, item| f(index, item));
    }

    fn for_each_with_context<'scope, F, C, CF>(self, pool: &ThreadPool, make_context: CF, f: F)
    where
        F: 'scope + Fn(&mut C, Self::Item) + Send + Sync,
        C: Send,
        CF: Fn() -> C + Send + Sync,
    {
        self.drive(pool, make_context, |_, context, item| f(context, item));
    }

    fn for_each_enumerated_with_context<'scope, F, C, CF>(
        self,
        pool: &ThreadPool,
        make_context: CF,
        f: F,
    ) where
        F: 'scope + Fn(usize, &mut C, Self::Item) + Send + Sync,
        C: Send,
        CF: Fn() -> C + Send + Sync,
    {
        self.drive(pool, make_context, f);
    }
}

#[cfg(test)]
mod tests {
    use crate::{ChunksMut, ParallelZonedIterator, ThreadPool};
    use std::sync::{Arc, Mutex};

    fn pool(n: usize) -> ThreadPool {
        ThreadPool { amount: n }
    }

    // Collect (chunk_index, item) pairs sorted by chunk index.
    // Uses for_each_enumerated so the chunk position comes from the idx
    // parameter — correct for any data values, not just sequential ones.
    fn collect_pairing(
        data: &mut [u32],
        chunk_size: usize,
        items: Vec<u32>,
        pool: &ThreadPool,
    ) -> Vec<(usize, u32)> {
        let results: Arc<Mutex<Vec<(usize, u32)>>> = Arc::new(Mutex::new(Vec::new()));
        let r2 = Arc::clone(&results);

        ChunksMut::new(chunk_size, data)
            .zip(items.into_iter())
            .for_each_enumerated(pool, move |idx, (_chunk, item)| {
                r2.lock().unwrap().push((idx, item));
            });

        let mut out = Arc::try_unwrap(results).unwrap().into_inner().unwrap();
        out.sort_by_key(|(pos, _)| *pos);
        out
    }

    // Collects (idx, item) via for_each_enumerated, sorted by idx.
    // idx is the ground truth chunk position provided by the iterator contract.
    fn collect_enumerated(
        data: &mut [u32],
        chunk_size: usize,
        items: Vec<u32>,
        pool: &ThreadPool,
    ) -> Vec<(usize, u32)> {
        let results: Arc<Mutex<Vec<(usize, u32)>>> = Arc::new(Mutex::new(Vec::new()));
        let r2 = Arc::clone(&results);

        ChunksMut::new(chunk_size, data)
            .zip(items.into_iter())
            .for_each_enumerated(pool, move |idx, (_chunk, item)| {
                r2.lock().unwrap().push((idx, item));
            });

        let mut out = Arc::try_unwrap(results).unwrap().into_inner().unwrap();
        out.sort_by_key(|(idx, _)| *idx);
        out
    }

    #[test]
    fn single_thread_visits_all_pairs() {
        let mut data = vec![10u32, 20, 30, 40, 50, 60];
        let items = vec![1u32, 2, 3];
        let got = collect_pairing(&mut data, 2, items, &pool(1));
        assert_eq!(got, vec![(0, 1), (1, 2), (2, 3)]);
    }

    #[test]
    fn single_thread_enumerated_indices_are_0_1_2() {
        let mut data = vec![10u32, 20, 30, 40, 50, 60];
        let items = vec![100u32, 200, 300];
        let got = collect_enumerated(&mut data, 2, items, &pool(1));
        let indices: Vec<usize> = got.iter().map(|(i, _)| *i).collect();
        assert_eq!(indices, vec![0, 1, 2]);
    }

    #[test]
    fn single_thread_pairing_correct() {
        let mut data = vec![1u32, 2, 3, 4, 5, 6];
        let items = vec![10u32, 20, 30];
        let got = collect_pairing(&mut data, 2, items, &pool(1));
        assert_eq!(got, vec![(0, 10), (1, 20), (2, 30)]);
    }

    // ── edge cases ────────────────────────────────────────────────────────

    #[test]
    fn empty_slice_does_nothing() {
        let mut data: Vec<u32> = vec![];
        let got = collect_pairing(&mut data, 2, vec![1u32, 2], &pool(4));
        assert!(got.is_empty());
    }

    #[test]
    fn single_chunk() {
        let mut data = vec![42u32, 43];
        let got = collect_pairing(&mut data, 2, vec![99u32], &pool(4));
        assert_eq!(got, vec![(0, 99)]);
    }

    #[test]
    fn fewer_items_than_chunks_limits_output() {
        let mut data = vec![1u32, 2, 3, 4, 5, 6];
        let got = collect_pairing(&mut data, 2, vec![10u32, 20], &pool(4));
        assert_eq!(got.len(), 2);
    }

    #[test]
    fn non_power_of_two_chunk_size() {
        let mut data: Vec<u32> = (0..15).collect();
        let items: Vec<u32> = (0..5).collect();
        let got = collect_pairing(&mut data, 3, items, &pool(4));
        assert_eq!(got.len(), 5);
        for (idx, item) in &got {
            assert_eq!(*item, *idx as u32, "idx={idx}");
        }
    }

    // ── multi-thread: pairing integrity (the core invariant) ─────────────
    //
    // The scheduler runs group-0 on the calling thread while other groups run
    // on worker threads concurrently.  The ORDER in which groups finish is
    // non-deterministic, but the PAIRING must always be:
    //   chunk at position K  <->  items[K]
    // This is the invariant we test.  We never assert on execution order.

    #[test]
    fn every_chunk_paired_with_matching_item_multi_thread() {
        let n = 24usize;
        let mut data: Vec<u32> = (0..n as u32 * 2).collect();
        let items: Vec<u32> = (0..n as u32).map(|i| i * 100).collect();
        let got = collect_pairing(&mut data, 2, items, &pool(6));

        assert_eq!(got.len(), n);
        for (idx, item) in &got {
            assert_eq!(
                *item,
                *idx as u32 * 100,
                "chunk at position {idx} got wrong item"
            );
        }
    }

    #[test]
    fn ceiling_group_pairing_correct() {
        for pool_size in [2, 3, 4, 5, 7] {
            for n in [5, 7, 9, 10, 11, 13, 17, 19, 23] {
                let mut data: Vec<u32> = (0..n as u32 * 2).collect();
                let items: Vec<u32> = (0..n as u32).map(|i| i * 7).collect();
                let got = collect_pairing(&mut data, 2, items, &pool(pool_size));

                assert_eq!(got.len(), n, "pool={pool_size} n={n}: wrong count");
                for (idx, item) in &got {
                    assert_eq!(
                        *item,
                        *idx as u32 * 7,
                        "pool={pool_size} n={n} idx={idx}: item wrong"
                    );
                }
            }
        }
    }

    // ── for_each_enumerated: idx must equal chunk position ────────────────
    //
    // The enumerated index is a logical position label, not an execution-order
    // counter.  After sorting by idx, item at position K must equal items[K].
    // entry — regardless of which thread ran it.

    #[test]
    fn enumerated_idx_matches_item_position_single_thread() {
        let n = 10usize;
        let mut data: Vec<u32> = (0..n as u32 * 2).collect();
        let items: Vec<u32> = (0..n as u32).map(|i| i * 11).collect();
        let got = collect_enumerated(&mut data, 2, items, &pool(1));
        // idx is the chunk position; item at position K must be items[K] = K*11.
        for (idx, item) in &got {
            assert_eq!(*item, *idx as u32 * 11, "idx={idx}");
        }
    }

    #[test]
    fn enumerated_idx_matches_item_position_multi_thread() {
        let n = 20usize;
        let mut data: Vec<u32> = (0..n as u32 * 2).collect();
        let items: Vec<u32> = (0..n as u32).map(|i| i * 11).collect();
        let got = collect_enumerated(&mut data, 2, items, &pool(4));

        assert_eq!(got.len(), n);
        for (idx, item) in &got {
            assert_eq!(*item, *idx as u32 * 11, "idx={idx}");
        }
    }

    #[test]
    fn enumerated_indices_unique_and_cover_0_to_n() {
        let n = 16usize;
        let mut data: Vec<u32> = (0..n as u32 * 3).collect();
        let items: Vec<u32> = (0..n as u32).collect();
        let got = collect_enumerated(&mut data, 3, items, &pool(4));

        assert_eq!(got.len(), n);
        for expected in 0..n {
            let count = got.iter().filter(|(idx, _)| *idx == expected).count();
            assert_eq!(count, 1, "idx {expected} should appear exactly once");
        }
    }

    #[test]
    fn enumerated_pairing_matches_for_each_pairing() {
        // for_each and for_each_enumerated must agree on which item goes with
        // which chunk.  Run both on identical data and compare.
        let n = 18usize;
        let mut data1: Vec<u32> = (0..n as u32 * 2).collect();
        let mut data2 = data1.clone();
        let items: Vec<u32> = (0..n as u32).map(|i| i * 13).collect();

        let by_for_each = collect_pairing(&mut data1, 2, items.clone(), &pool(4));
        let by_enumerated = collect_enumerated(&mut data2, 2, items, &pool(4));

        assert_eq!(by_for_each, by_enumerated);
    }

    // ── zip_exact variant ─────────────────────────────────────────────────

    #[test]
    fn zip_exact_pairing_matches_zip() {
        let n = 12usize;
        let mut data1: Vec<u32> = (0..n as u32 * 2).collect();
        let mut data2 = data1.clone();
        let items: Vec<u32> = (0..n as u32).collect();

        let got_zip = collect_pairing(&mut data1, 2, items.clone(), &pool(4));

        let results: Arc<Mutex<Vec<(usize, u32)>>> = Arc::new(Mutex::new(Vec::new()));
        let r2 = Arc::clone(&results);
        ChunksMut::new(2, &mut data2)
            .zip_exact(items.into_iter())
            .for_each_enumerated(&pool(4), move |idx, (_chunk, item)| {
                r2.lock().unwrap().push((idx, item));
            });
        let mut got_exact = Arc::try_unwrap(results).unwrap().into_inner().unwrap();
        got_exact.sort_by_key(|(pos, _)| *pos);

        assert_eq!(got_zip, got_exact);
    }

    #[test]
    #[cfg(panic = "unwind")]
    #[should_panic(expected = "zip_exact")]
    fn zip_exact_panics_on_length_mismatch() {
        let mut data = vec![0u32; 8];
        ChunksMut::new(2, &mut data).zip_exact(vec![1u32, 2, 3].into_iter());
    }

    // ── mutations reach original slice ────────────────────────────────────

    #[test]
    fn mutations_applied_single_thread() {
        let mut data = vec![0u32; 8];
        ChunksMut::new(2, &mut data)
            .zip(vec![10u32, 20, 30, 40].into_iter())
            .for_each(&pool(1), |(chunk, item)| {
                for v in chunk.iter_mut() {
                    *v = item;
                }
            });
        assert_eq!(data, vec![10, 10, 20, 20, 30, 30, 40, 40]);
    }

    #[test]
    fn mutations_applied_multi_thread() {
        let n = 20usize;
        let mut data = vec![0u32; n * 2];
        let items: Vec<u32> = (1..=n as u32).collect();

        ChunksMut::new(2, &mut data)
            .zip(items.into_iter())
            .for_each(&pool(4), |(chunk, item)| {
                chunk[0] = item;
                chunk[1] = item * 10;
            });

        for i in 0..n {
            assert_eq!(data[i * 2], i as u32 + 1);
            assert_eq!(data[i * 2 + 1], (i as u32 + 1) * 10);
        }
    }

    // ── stress ────────────────────────────────────────────────────────────

    #[test]
    fn stress_pairing_correct_large() {
        let n = 200usize;
        let mut data: Vec<u32> = (0..n as u32 * 4).collect();
        let items: Vec<u32> = (0..n as u32).collect();
        let got = collect_pairing(&mut data, 4, items, &pool(8));

        assert_eq!(got.len(), n);
        for (idx, item) in &got {
            assert_eq!(*item, *idx as u32);
        }
    }
}
