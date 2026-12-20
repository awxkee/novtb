/*
 * // Copyright (c) Radzivon Bartoshyk 6/2025. All rights reserved.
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
#![deny(clippy::float_arithmetic)]

mod backend;
mod range;
mod steal;
mod zip;
mod zip_exact;

pub use range::{parallel_range, parallel_range_with_context};
use steal::RawChunks;
pub use zip::{ZipChunks, ZipChunksExact};
pub use zip_exact::{ZipChunksExactMut, ZipChunksExactMutExact};

/// How many threads a parallel call may use, the calling thread included.
///
/// Creating one is free. The default native backend shares worker threads
/// across the process, starts them on demand and reuses them between calls.
pub struct ThreadPool {
    amount: usize,
}

impl ThreadPool {
    pub fn new(size: usize) -> ThreadPool {
        ThreadPool {
            amount: size.max(1),
        }
    }

    pub fn thread_count(&self) -> usize {
        self.amount
    }

    /// Calls `job` once with every index in `0..thread_count()`, with index 0
    /// on the calling thread.
    ///
    /// The default native backend makes enough workers available for the
    /// remaining indices to run concurrently. The Rayon backend schedules
    /// the remaining indices as tasks on its pool.
    pub fn parallel_for<'scope, F>(&self, job: F)
    where
        F: 'scope + Fn(usize) + Send + Sync,
    {
        backend::run_lanes(self.amount, backend::LaneMode::Dedicated, &job);
    }
}

/// Parallel iterator over mutable non-overlapping chunks of a slice
#[derive(Debug)]
pub struct ChunksExactMut<'data, T: Send> {
    chunk_size: usize,
    slice: &'data mut [T],
    rem: &'data mut [T],
}

impl<'data, T: Send> ChunksExactMut<'data, T> {
    pub fn new(chunk_size: usize, slice: &'data mut [T]) -> Self {
        let rem_len = slice.len() % chunk_size;
        let len = slice.len() - rem_len;
        let (slice, rem) = slice.split_at_mut(len);
        Self {
            chunk_size,
            slice,
            rem,
        }
    }

    pub fn take(mut self, n: usize) -> Self {
        let max_len = self.chunk_size.saturating_mul(n).min(self.slice.len());
        // re-split so rem is correctly updated to whatever is left after truncation
        let (slice, rem) = self.slice.split_at_mut(max_len);
        // if there was already a remainder from construction, it stays in self.rem
        // but the new truncated tail becomes the new remainder
        self.slice = slice;
        self.rem = rem;
        self
    }

    pub fn skip(mut self, n: usize) -> Self {
        let skip_len = self.chunk_size.saturating_mul(n).min(self.slice.len());
        self.slice = &mut self.slice[skip_len..];
        self
    }

    pub fn len(&self) -> usize {
        self.slice.len() / self.chunk_size
    }

    pub fn is_empty(&self) -> bool {
        self.slice.is_empty()
    }

    /// Return the remainder of the original slice that is not going to be
    /// returned by the iterator. The returned slice has at most `chunk_size-1`
    /// elements.
    ///
    /// Note that this has to consume `self` to return the original lifetime of
    /// the data, which prevents this from actually being used as a parallel
    /// iterator since that also consumes. This method is provided for parity
    /// with `std::iter::ChunksExactMut`, but consider calling `remainder()` or
    /// `take_remainder()` as alternatives.
    pub fn into_remainder(self) -> &'data mut [T] {
        self.rem
    }

    /// Return the remainder of the original slice that is not going to be
    /// returned by the iterator. The returned slice has at most `chunk_size-1`
    /// elements.
    ///
    /// Consider `take_remainder()` if you need access to the data with its
    /// original lifetime, rather than borrowing through `&mut self` here.
    pub fn remainder(&mut self) -> &mut [T] {
        self.rem
    }

    /// Return the remainder of the original slice that is not going to be
    /// returned by the iterator. The returned slice has at most `chunk_size-1`
    /// elements. Subsequent calls will return an empty slice.
    pub fn take_remainder(&mut self) -> &'data mut [T] {
        std::mem::take(&mut self.rem)
    }
}

/// Parallel iterator over mutable non-overlapping chunks of a slice
#[derive(Debug)]
pub struct ChunksMut<'data, T: Send> {
    chunk_size: usize,
    slice: &'data mut [T],
}

impl<'data, T: Send> ChunksMut<'data, T> {
    pub fn new(chunk_size: usize, slice: &'data mut [T]) -> Self {
        Self { chunk_size, slice }
    }

    pub fn take(mut self, n: usize) -> Self {
        let max_len = self.chunk_size.saturating_mul(n).min(self.slice.len());
        self.slice = &mut self.slice[..max_len];
        self
    }

    pub fn skip(mut self, n: usize) -> Self {
        let skip_len = self.chunk_size.saturating_mul(n).min(self.slice.len());
        self.slice = &mut self.slice[skip_len..];
        self
    }

    pub fn len(&self) -> usize {
        self.slice.len().div_ceil(self.chunk_size)
    }

    pub fn is_empty(&self) -> bool {
        self.slice.is_empty()
    }
}

pub trait TbSliceMut<T: Send> {
    /// Returns a plain mutable slice, which is used to implement the rest of
    /// the parallel methods.
    fn as_tb_slice_mut(&mut self) -> &mut [T];

    #[track_caller]
    fn tb_par_chunks_exact_mut(&mut self, chunk_size: usize) -> ChunksExactMut<'_, T> {
        assert!(chunk_size != 0, "chunk_size must not be zero");
        ChunksExactMut::new(chunk_size, self.as_tb_slice_mut())
    }

    #[track_caller]
    fn tb_par_chunks_mut(&mut self, chunk_size: usize) -> ChunksMut<'_, T> {
        assert!(chunk_size != 0, "chunk_size must not be zero");
        ChunksMut::new(chunk_size, self.as_tb_slice_mut())
    }
}

impl<T: Send> TbSliceMut<T> for [T] {
    #[inline]
    fn as_tb_slice_mut(&mut self) -> &mut [T] {
        self
    }
}

pub trait ParallelZonedIterator: Sized + Send {
    /// The type of item that this parallel iterator produces.
    /// For example, if you use the [`for_each`] method, this is the type of
    /// item that your closure will be invoked with.
    ///
    /// [`for_each`]: #method.for_each
    type Item: Send;

    fn for_each<'scope, F>(self, thread_pool: &ThreadPool, f: F)
    where
        F: 'scope + Fn(Self::Item) + Send + Sync;

    fn for_each_enumerated<'scope, F>(self, thread_pool: &ThreadPool, f: F)
    where
        F: 'scope + Fn(usize, Self::Item) + Send + Sync;
    fn for_each_with_context<'scope, F, C, CF>(self, pool: &ThreadPool, make_context: CF, f: F)
    where
        F: 'scope + Fn(&mut C, Self::Item) + Send + Sync,
        C: Send,
        CF: Fn() -> C + Send + Sync;

    fn for_each_enumerated_with_context<'scope, F, C, CF>(
        self,
        pool: &ThreadPool,
        make_context: CF,
        f: F,
    ) where
        F: 'scope + Fn(usize, &mut C, Self::Item) + Send + Sync,
        C: Send,
        CF: Fn() -> C + Send + Sync;
}

impl<'data, T: Send> ChunksExactMut<'data, T> {
    fn drive<C, CF, F>(self, pool: &ThreadPool, make_context: CF, f: F)
    where
        CF: Fn() -> C + Sync,
        F: Fn(usize, &mut C, &'data mut [T]) + Sync,
    {
        // `slice` is always a whole number of chunks.
        let chunks = RawChunks::new(self.slice, self.chunk_size);
        steal::drive(pool.amount, chunks, make_context, f);
    }
}

impl<'data, T: Send> ParallelZonedIterator for ChunksExactMut<'data, T> {
    type Item = &'data mut [T];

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

impl<'data, T: Send> ChunksMut<'data, T> {
    fn drive<C, CF, F>(self, pool: &ThreadPool, make_context: CF, f: F)
    where
        CF: Fn() -> C + Sync,
        F: Fn(usize, &mut C, &'data mut [T]) + Sync,
    {
        if self.slice.is_empty() {
            return;
        }
        let chunks = RawChunks::new(self.slice, self.chunk_size);
        steal::drive(pool.amount, chunks, make_context, f);
    }
}

impl<'data, T: Send> ParallelZonedIterator for ChunksMut<'data, T> {
    type Item = &'data mut [T];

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
