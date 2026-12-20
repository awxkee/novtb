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
use crate::{ThreadPool, steal};

/// Calls `f` once with every index in `0..cap`.
pub fn parallel_range<'scope, F>(thread_pool: &ThreadPool, cap: usize, f: F)
where
    F: 'scope + Fn(usize) + Send + Sync,
{
    steal::steal(thread_pool.amount, cap, &|cursor| {
        while let Some(block) = cursor.next() {
            block.for_each(&f);
        }
    });
}

/// Calls `f` once with every index in `0..cap`. Each thread builds one
/// context with `make_context` and reuses it for all of its indices.
pub fn parallel_range_with_context<'scope, F, C, CF>(
    thread_pool: &ThreadPool,
    cap: usize,
    make_context: CF,
    f: F,
) where
    F: 'scope + Fn(usize, &mut C) + Send + Sync,
    C: Send,
    CF: Fn() -> C + Send + Sync,
{
    steal::steal(thread_pool.amount, cap, &|cursor| {
        // A thread that starts after the work ran out builds no context.
        let Some(mut block) = cursor.next() else {
            return;
        };
        let mut context = make_context();
        loop {
            block.for_each(|index| f(index, &mut context));
            match cursor.next() {
                Some(next) => block = next,
                None => break,
            }
        }
    });
}
