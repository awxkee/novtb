/*
 * // Copyright (c) Radzivon Bartoshyk 12/2026. All rights reserved.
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

//! Work distribution shared by every parallel entry point.
//!
//! Work is `len` indexed items. Lanes pull blocks of indices from one shared
//! [`Cursor`] until it runs dry, so a lane that finishes early (faster core,
//! cheaper items, late start of the others) keeps taking what is left instead
//! of idling next to a fixed zone. Scheduling is type-erased: callers pass a
//! `&dyn` lane, which keeps its own specialized per-item loop.

use crate::ThreadPool;
use crate::backend::{self, LaneMode};
use std::cell::UnsafeCell;
use std::marker::PhantomData;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Blocks per lane the work is cut into. More blocks balance better, fewer
/// keep neighbouring items on one core.
const BLOCKS_PER_LANE: usize = 16;

/// Hands out `0..len` in blocks, every index exactly once.
pub(crate) struct Cursor {
    next: AtomicUsize,
    len: usize,
    grain: usize,
    /// `next` cannot overflow when every lane adds one block past `len`.
    add: bool,
}

impl Cursor {
    fn new(len: usize, grain: usize, lanes: usize) -> Self {
        Self {
            next: AtomicUsize::new(0),
            len,
            grain,
            add: len <= usize::MAX - lanes.saturating_mul(grain),
        }
    }

    #[inline]
    pub(crate) fn next(&self) -> Option<Range<usize>> {
        let mut start = self.next.load(Ordering::Relaxed);
        if self.add {
            // The load keeps a lane from adding more than once past `len`.
            if start >= self.len {
                return None;
            }
            start = self.next.fetch_add(self.grain, Ordering::Relaxed);
            if start >= self.len {
                return None;
            }
            return Some(start..self.len.min(start + self.grain));
        }
        while start < self.len {
            let end = start.saturating_add(self.grain).min(self.len);
            match self
                .next
                .compare_exchange_weak(start, end, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return Some(start..end),
                Err(next) => start = next,
            }
        }
        None
    }
}

/// Stops the other lanes from taking more blocks when a lane unwinds.
struct Abort<'a>(&'a Cursor);

impl Drop for Abort<'_> {
    fn drop(&mut self) {
        self.0.next.store(self.0.len, Ordering::Relaxed);
    }
}

/// Runs `lane` on up to as many threads as `pool` has, which share one cursor over
/// `0..len`. Returns when every index was handed out and every lane is done.
pub(crate) fn steal(pool: &ThreadPool, len: usize, lane: &(dyn Fn(&Cursor) + Sync)) {
    if len == 0 {
        return;
    }
    let lanes = pool.amount.clamp(1, len);
    let grain = if lanes == 1 {
        len
    } else {
        (len / lanes.saturating_mul(BLOCKS_PER_LANE)).max(1)
    };
    let cursor = Cursor::new(len, grain, lanes);
    if lanes == 1 {
        lane(&cursor);
        return;
    }
    backend::run_lanes(pool.backend(), lanes, LaneMode::Reclaimable, &|_| {
        let abort = Abort(&cursor);
        lane(&cursor);
        std::mem::forget(abort);
    });
}

/// Indexed source of items for [`drive`].
pub(crate) trait Producer: Sync {
    type Item;

    fn len(&self) -> usize;

    /// Caller keeps `index < self.len()` and asks for every index at most once.
    unsafe fn get(&self, index: usize) -> Self::Item;
}

/// Visits every item of `producer` once, with its index and the context of
/// the lane that got it. Each lane builds one context.
pub(crate) fn drive<P, C, CF, F>(pool: &ThreadPool, producer: P, make_context: CF, f: F)
where
    P: Producer,
    CF: Fn() -> C + Sync,
    F: Fn(usize, &mut C, P::Item) + Sync,
{
    steal(pool, producer.len(), &|cursor| {
        // A lane that starts after the work ran out builds no context.
        let Some(mut block) = cursor.next() else {
            return;
        };
        let mut context = make_context();
        loop {
            for index in block {
                // SAFETY: the cursor yields each index below `len` once.
                f(index, &mut context, unsafe { producer.get(index) });
            }
            match cursor.next() {
                Some(next) => block = next,
                None => break,
            }
        }
    });
}

/// Mutable chunks of a slice, addressable by chunk index.
pub(crate) struct RawChunks<'data, T> {
    ptr: *mut T,
    len: usize,
    chunk_size: usize,
    _slice: PhantomData<&'data mut [T]>,
}

// SAFETY: hands out disjoint `&mut [T]`, same as sending them to threads.
unsafe impl<T: Send> Sync for RawChunks<'_, T> {}

impl<'data, T> RawChunks<'data, T> {
    /// Chunks of `chunk_size`, the last one shorter if the slice does not
    /// divide evenly.
    pub(crate) fn new(slice: &'data mut [T], chunk_size: usize) -> Self {
        Self {
            ptr: slice.as_mut_ptr(),
            len: slice.len(),
            chunk_size,
            _slice: PhantomData,
        }
    }
}

impl<'data, T: Send> Producer for RawChunks<'data, T> {
    type Item = &'data mut [T];

    #[inline]
    fn len(&self) -> usize {
        self.len.div_ceil(self.chunk_size)
    }

    #[inline]
    unsafe fn get(&self, index: usize) -> Self::Item {
        let start = index * self.chunk_size;
        let len = self.chunk_size.min(self.len - start);
        // SAFETY: in bounds for `index < len()`, and chunks of distinct
        // indices do not overlap.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.add(start), len) }
    }
}

/// Chunks paired with items moved out of a buffer by index.
struct ZipProducer<'data, 'items, T, U> {
    chunks: RawChunks<'data, T>,
    items: &'items [UnsafeCell<Option<U>>],
}

// SAFETY: each slot is accessed only by the lane that got its index. The
// caller owns the buffer and drops it after all lanes have finished.
unsafe impl<T: Send, U: Send> Sync for ZipProducer<'_, '_, T, U> {}

impl<'data, T: Send, U: Send> Producer for ZipProducer<'data, '_, T, U> {
    type Item = (&'data mut [T], U);

    #[inline]
    fn len(&self) -> usize {
        self.items.len()
    }

    #[inline]
    unsafe fn get(&self, index: usize) -> Self::Item {
        // SAFETY: each slot starts initialized and is taken at most once.
        // There are at least as many chunks as slots.
        unsafe {
            let item = (*self.items[index].get()).take().unwrap();
            (self.chunks.get(index), item)
        }
    }
}

/// Pairs chunks of `slice` with items from `other` until either side ends.
pub(crate) fn drive_zip<'data, T, I, C, CF, F>(
    pool: &ThreadPool,
    slice: &'data mut [T],
    chunk_size: usize,
    other: I,
    make_context: CF,
    f: F,
) where
    T: Send,
    I: Iterator,
    I::Item: Send,
    CF: Fn() -> C + Sync,
    F: Fn(usize, &mut C, (&'data mut [T], I::Item)) + Sync,
{
    if slice.is_empty() {
        return;
    }
    let total = slice.len().div_ceil(chunk_size);
    if pool.amount <= 1 || total == 1 || other.size_hint().1 == Some(1) {
        let mut context = None;
        for (index, pair) in slice.chunks_mut(chunk_size).zip(other).enumerate() {
            f(index, context.get_or_insert_with(&make_context), pair);
        }
        return;
    }
    let items: Vec<_> = other
        .take(total)
        .map(|item| UnsafeCell::new(Some(item)))
        .collect();
    let producer = ZipProducer {
        chunks: RawChunks::new(slice, chunk_size),
        items: &items,
    };
    drive(pool, producer, make_context, f);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_stops_at_usize_max() {
        let cursor = Cursor {
            next: AtomicUsize::new(usize::MAX - 2),
            len: usize::MAX,
            grain: 3,
            add: false,
        };
        assert_eq!(cursor.next(), Some(usize::MAX - 2..usize::MAX));
        assert_eq!(cursor.next(), None);
    }

    #[test]
    fn cursor_adds_only_when_it_cannot_overflow() {
        assert!(Cursor::new(1000, 5, 12).add);
        assert!(Cursor::new(usize::MAX - 60, 5, 12).add);
        assert!(!Cursor::new(usize::MAX - 59, 5, 12).add);
        assert!(!Cursor::new(usize::MAX, usize::MAX / 192, 12).add);

        for cursor in [
            Cursor::new(10, 4, 3),
            Cursor {
                add: false,
                ..Cursor::new(10, 4, 3)
            },
        ] {
            assert_eq!(cursor.next(), Some(0..4));
            assert_eq!(cursor.next(), Some(4..8));
            assert_eq!(cursor.next(), Some(8..10));
            assert_eq!(cursor.next(), None);
            assert_eq!(cursor.next(), None);
        }
    }
}
