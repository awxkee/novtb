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

//! Core affinity of worker threads.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, Ordering};

/// Where worker threads are allowed to run.
///
/// Pinning keeps a worker on one core, which helps cache locality when the
/// machine is otherwise idle. It gets in the scheduler's way when cores are
/// shared with other work, so it can be turned off.
///
/// The `NOVTB_PINNING` environment variable overrides what the program asks
/// for: `0`, `off` or `none` turn pinning off, `1`, `on` or `spread` turn it
/// on. It is read once, when the first worker starts.
///
/// The default is [`Pinning::Spread`], except on Android and iOS, where it
/// is [`Pinning::None`]: phones mix fast and slow cores, move apps between
/// sets of them, and place threads better than a fixed pin does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Pinning {
    /// Each worker is pinned to one core. Cores are handed out in turn, one
    /// hardware thread per physical core before any second one, faster cores
    /// first where the system reports core speeds. Every process starts at
    /// a different core among those of about the same speed, so that
    /// several of them do not pile onto the same cores. The calling thread
    /// is never pinned.
    ///
    /// Has no effect where the system has no thread affinity (wasm, macOS on
    /// Apple silicon).
    Spread,
    /// Workers are left to the system's scheduler.
    None,
}

impl Default for Pinning {
    fn default() -> Self {
        if DEFAULT == NONE {
            Pinning::None
        } else {
            Pinning::Spread
        }
    }
}

const SPREAD: u8 = 0;
const NONE: u8 = 1;
const DEFAULT: u8 = if cfg!(any(target_os = "android", target_os = "ios")) {
    NONE
} else {
    SPREAD
};

static SHARED: AtomicU8 = AtomicU8::new(DEFAULT);

/// Sets the pinning of the workers behind [`ThreadPool::shared`].
///
/// Applies to workers started from now on; the ones already running keep
/// what they had until they exit, a few seconds after they run out of work.
/// Call it before the first parallel work to cover all of them. Pools made
/// with [`ThreadPool::new`] are not affected, see
/// [`ThreadPoolBuilder::pinning`].
///
/// [`ThreadPool::shared`]: crate::ThreadPool::shared
/// [`ThreadPool::new`]: crate::ThreadPool::new
/// [`ThreadPoolBuilder::pinning`]: crate::ThreadPoolBuilder::pinning
pub fn set_shared_pinning(pinning: Pinning) {
    let value = match pinning {
        Pinning::Spread => SPREAD,
        Pinning::None => NONE,
    };
    SHARED.store(value, Ordering::Relaxed);
}

/// What the workers behind `ThreadPool::shared` are started with.
pub(crate) fn shared() -> Pinning {
    match SHARED.load(Ordering::Relaxed) {
        NONE => Pinning::None,
        _ => Pinning::Spread,
    }
}

/// `NOVTB_PINNING`, if it is set to something understood.
fn from_environment() -> Option<Pinning> {
    static VALUE: OnceLock<Option<Pinning>> = OnceLock::new();
    *VALUE.get_or_init(|| {
        let value = std::env::var("NOVTB_PINNING").ok()?;
        parse(&value)
    })
}

fn parse(value: &str) -> Option<Pinning> {
    match value.trim().to_ascii_lowercase().as_str() {
        "0" | "off" | "none" | "false" => Some(Pinning::None),
        "1" | "on" | "spread" | "true" => Some(Pinning::Spread),
        _ => None,
    }
}

/// The cores a thread could use before it was pinned here, if it was.
pub(crate) type Unpinned = Option<std::sync::Arc<[usize]>>;

/// Applies `pinning` to the calling worker thread, which has just started.
/// `inherited` is [`unpinned`] of the thread that started it: a new thread
/// starts with the affinity of that one, pin included.
pub(crate) fn apply(pinning: Pinning, inherited: Unpinned) {
    match from_environment().unwrap_or(pinning) {
        Pinning::Spread => ring::pin_current_thread(inherited),
        Pinning::None => {
            if let Some(cores) = inherited {
                ring::allow(&cores);
            }
        }
    }
}

/// What the calling thread could use before it was pinned here.
pub(crate) fn unpinned() -> Unpinned {
    ring::unpinned()
}

/// `available_parallelism`, not thrown off by a pin made here: some systems
/// count the cores of the calling thread.
pub(crate) fn allowed_parallelism() -> usize {
    match unpinned() {
        Some(cores) if !cores.is_empty() => cores.len(),
        _ => std::thread::available_parallelism().map_or(1, |n| n.get()),
    }
}

#[cfg(target_family = "wasm")]
mod ring {
    use super::Unpinned;

    pub(super) fn pin_current_thread(_inherited: Unpinned) {}
    pub(super) fn allow(_cores: &[usize]) {}
    pub(super) fn unpinned() -> Unpinned {
        None
    }
}

#[cfg(not(target_family = "wasm"))]
mod ring {
    use super::{Unpinned, order};
    use core_affinity::CoreId;
    use std::cell::RefCell;
    use std::hash::{BuildHasher, Hasher};
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicUsize, Ordering};

    thread_local! {
        static UNPINNED: RefCell<Unpinned> = const { RefCell::new(None) };
    }

    pub(super) fn unpinned() -> Unpinned {
        // A thread that is exiting may have destroyed this already, and it
        // may still start a pool from another destructor.
        UNPINNED
            .try_with(|cores| cores.borrow().clone())
            .ok()
            .flatten()
    }

    /// The cores workers are pinned to, in the order they get them.
    static RING: OnceLock<Vec<CoreId>> = OnceLock::new();
    static NEXT: AtomicUsize = AtomicUsize::new(0);

    pub(super) fn pin_current_thread(inherited: Unpinned) {
        // Miri has no affinity syscalls.
        if cfg!(miri) {
            return;
        }
        let before = inherited.unwrap_or_else(|| {
            let cores = core_affinity::get_core_ids().unwrap_or_default();
            cores.iter().map(|core| core.id).collect()
        });
        let cores = RING.get_or_init(|| {
            // The first pinned worker gets here, and it has the affinity of
            // the thread that started it: normally everything the process
            // is allowed, which is what a cpuset or `taskset` left of it.
            //
            // Randomly keyed per process, so processes started alike (every
            // container's process 1, say) still begin at different cores.
            let seed = std::collections::hash_map::RandomState::new()
                .build_hasher()
                .finish();
            order::spread(&order::read(&before), seed)
                .into_iter()
                .map(|id| CoreId { id })
                .collect()
        });
        // With one core there is nothing to spread over, and the worker is
        // confined to it already.
        if cores.len() < 2 {
            return;
        }
        let turn = NEXT.fetch_add(1, Ordering::Relaxed);
        if core_affinity::set_for_current(cores[turn % cores.len()]) {
            let _ = UNPINNED.try_with(|cores| *cores.borrow_mut() = Some(before));
        }
    }

    /// Lets the calling thread run on all of `cores`.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(super) fn allow(cores: &[usize]) {
        // SAFETY: an all-zero `cpu_set_t` is an empty set, `CPU_SET` is
        // given indices inside it, and the set outlives the call.
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            let mut any = false;
            for &core in cores {
                // `CPU_SETSIZE` is a `usize` already on some targets.
                #[allow(clippy::unnecessary_cast)]
                let fits = core < libc::CPU_SETSIZE as usize;
                if fits {
                    libc::CPU_SET(core, &mut set);
                    any = true;
                }
            }
            if any {
                libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set);
            }
        }
    }

    /// Elsewhere a new thread does not start with a pin: Windows gives it
    /// the affinity of the process, and macOS has no pinning to inherit.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    pub(super) fn allow(_cores: &[usize]) {}
}

/// The order in which cores are handed to workers.
#[cfg(any(not(target_family = "wasm"), test))]
mod order {
    /// What is known about one hardware thread.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) struct Cpu {
        pub(super) id: usize,
        /// Hardware threads with the same key share a physical core.
        pub(super) core: (usize, usize),
        /// Relative speed, higher is faster; 0 when unknown.
        pub(super) speed: u64,
    }

    /// One hardware thread of every physical core, fastest cores first, then
    /// the second hardware thread of every core, and so on. Cores of about
    /// the same speed keep the order they came in, but `seed` picks which
    /// of them is first, so that processes with different seeds start on
    /// different cores without any of them starting on a slower one.
    pub(super) fn spread(cpus: &[Cpu], seed: u64) -> Vec<usize> {
        // Physical cores in order of first appearance.
        let mut cores: Vec<(u64, Vec<usize>)> = Vec::new();
        let mut keys: Vec<(usize, usize)> = Vec::new();
        for cpu in cpus {
            match keys.iter().position(|key| *key == cpu.core) {
                Some(at) => {
                    cores[at].0 = cores[at].0.max(cpu.speed);
                    cores[at].1.push(cpu.id);
                }
                None => {
                    keys.push(cpu.core);
                    cores.push((cpu.speed, vec![cpu.id]));
                }
            }
        }
        cores.sort_by_key(|(speed, _)| std::cmp::Reverse(*speed));
        // Top frequencies differ a little between cores of one kind, and
        // a lot between kinds.
        let mut at = 0;
        while at < cores.len() {
            let fastest = cores[at].0;
            let similar = |speed: u64| speed.saturating_mul(100) >= fastest.saturating_mul(85);
            let len = cores[at..]
                .iter()
                .take_while(|(speed, _)| similar(*speed))
                .count();
            cores[at..at + len].rotate_left((seed % len as u64) as usize);
            at += len;
        }
        let mut order = Vec::with_capacity(cpus.len());
        let mut round = 0;
        while order.len() < cpus.len() {
            order.extend(cores.iter().filter_map(|(_, ids)| ids.get(round)));
            round += 1;
        }
        order
    }

    /// Looks up the topology of the given hardware threads.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(super) fn read(ids: &[usize]) -> Vec<Cpu> {
        let number = |id: usize, file: &str| -> Option<u64> {
            std::fs::read_to_string(format!("/sys/devices/system/cpu/cpu{id}/{file}"))
                .ok()?
                .trim()
                .parse()
                .ok()
        };
        ids.iter()
            .map(|&id| {
                let package = number(id, "topology/physical_package_id");
                let core = number(id, "topology/core_id");
                Cpu {
                    id,
                    core: match (package, core) {
                        (Some(package), Some(core)) => (package as usize, core as usize),
                        // Unknown: a core of its own.
                        _ => (usize::MAX, id),
                    },
                    // arm64 reports a capacity. x86 does not, but hybrid
                    // parts give their faster cores a higher top frequency.
                    speed: number(id, "cpu_capacity")
                        .or_else(|| number(id, "cpufreq/cpuinfo_max_freq"))
                        .unwrap_or(0),
                }
            })
            .collect()
    }

    /// Without topology every hardware thread counts as a core of its own.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    #[cfg_attr(target_family = "wasm", allow(dead_code))]
    pub(super) fn read(ids: &[usize]) -> Vec<Cpu> {
        ids.iter()
            .map(|&id| Cpu {
                id,
                core: (usize::MAX, id),
                speed: 0,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::order::{Cpu, spread};
    use super::{Pinning, parse};

    fn cpu(id: usize, core: usize, speed: u64) -> Cpu {
        Cpu {
            id,
            core: (0, core),
            speed,
        }
    }

    #[test]
    fn siblings_come_after_every_core_was_used_once() {
        // Adjacent numbering: 0/1 share a core, 2/3 the next.
        let adjacent: Vec<Cpu> = (0..8).map(|id| cpu(id, id / 2, 0)).collect();
        assert_eq!(spread(&adjacent, 0), [0, 2, 4, 6, 1, 3, 5, 7]);
        // Split numbering: 0 and 4 share a core. Already spread.
        let split: Vec<Cpu> = (0..8).map(|id| cpu(id, id % 4, 0)).collect();
        assert_eq!(spread(&split, 0), [0, 1, 2, 3, 4, 5, 6, 7]);
    }

    #[test]
    fn faster_cores_come_first() {
        // Four slow cores numbered before two fast ones with two threads.
        let mut cpus: Vec<Cpu> = (0..4).map(|id| cpu(id, id, 1000)).collect();
        cpus.extend([
            cpu(4, 4, 3000),
            cpu(5, 4, 3000),
            cpu(6, 5, 3000),
            cpu(7, 5, 3000),
        ]);
        assert_eq!(spread(&cpus, 0), [4, 6, 0, 1, 2, 3, 5, 7]);
    }

    #[test]
    fn processes_start_on_different_cores_of_the_fastest_kind() {
        // Four slow cores, then four fast ones with two threads each and
        // slightly different top frequencies.
        let mut cpus: Vec<Cpu> = (0..4).map(|id| cpu(id, id, 3800)).collect();
        cpus.extend((4..12).map(|id| cpu(id, 2 + id / 2, 5000 + 50 * (id as u64 / 2))));
        let mut firsts = std::collections::HashSet::new();
        for seed in 0..64 {
            let order = spread(&cpus, seed);
            // One thread of each fast core, the slow cores, then siblings.
            let cores = |ids: &[usize]| {
                let mut cores: Vec<usize> = ids.iter().map(|id| cpus[*id].core.1).collect();
                cores.sort();
                cores
            };
            assert_eq!(cores(&order[..4]), [4, 5, 6, 7], "seed {seed}");
            assert_eq!(cores(&order[4..8]), [0, 1, 2, 3], "seed {seed}");
            assert_eq!(cores(&order[8..]), [4, 5, 6, 7], "seed {seed}");
            firsts.insert(order[0]);
        }
        assert_eq!(firsts.len(), 4);
    }

    #[test]
    fn unknown_topology_keeps_the_given_order() {
        let cpus: Vec<Cpu> = [3, 9, 4]
            .into_iter()
            .map(|id| Cpu {
                id,
                core: (usize::MAX, id),
                speed: 0,
            })
            .collect();
        assert_eq!(spread(&cpus, 0), [3, 9, 4]);
        assert!(spread(&[], 0).is_empty());
    }

    /// A worker with pinning off, started by a pinned worker, gets back all
    /// the cores. Linux is where threads inherit a pin.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn an_inherited_pin_is_released() {
        std::thread::spawn(|| {
            let allowed = core_affinity::get_core_ids().unwrap();
            if allowed.len() < 2 {
                return;
            }
            assert!(core_affinity::set_for_current(allowed[1]));
            let child = std::thread::spawn(|| core_affinity::get_core_ids().unwrap());
            assert_eq!(child.join().unwrap(), [allowed[1]]);
            let all: Vec<usize> = allowed.iter().map(|core| core.id).collect();
            let child = std::thread::spawn(move || {
                super::ring::allow(&all);
                core_affinity::get_core_ids().unwrap()
            });
            assert_eq!(child.join().unwrap(), allowed);
        })
        .join()
        .unwrap();
    }

    /// The same through the pools: a pool with pinning off, made on a pinned
    /// worker of another pool, is not confined to that worker's core, and
    /// gets no more than the thread that started the pinned worker had.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cfg_attr(miri, ignore = "nothing is pinned under Miri")]
    #[test]
    fn a_pool_without_pinning_made_on_a_pinned_worker_is_not_pinned() {
        use crate::ThreadPool;
        use std::sync::Mutex;
        if super::from_environment().is_some() {
            return;
        }
        std::thread::spawn(|| {
            let mut allowed = core_affinity::get_core_ids().unwrap();
            if allowed.len() < 2 {
                return;
            }
            // Give up all but two cores, as an application may.
            allowed.truncate(2);
            super::ring::allow(&[allowed[0].id, allowed[1].id]);
            assert_eq!(core_affinity::get_core_ids().unwrap(), allowed);
            let caller = std::thread::current().id();
            let seen = Mutex::new(Vec::new());
            let outer = ThreadPool::builder()
                .threads(2)
                .pinning(Pinning::Spread)
                .build();
            let gate = std::sync::Barrier::new(2);
            outer.parallel_for(|_| {
                gate.wait();
                if std::thread::current().id() == caller {
                    return;
                }
                let pinned = std::thread::current().id();
                assert_eq!(core_affinity::get_core_ids().unwrap().len(), 1);
                let inner = ThreadPool::builder()
                    .threads(2)
                    .pinning(Pinning::None)
                    .build();
                let gate = std::sync::Barrier::new(2);
                inner.parallel_for(|_| {
                    gate.wait();
                    if std::thread::current().id() != pinned {
                        seen.lock()
                            .unwrap()
                            .push(core_affinity::get_core_ids().unwrap());
                    }
                });
            });
            assert_eq!(seen.into_inner().unwrap(), [allowed]);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn default_by_target() {
        let phone = cfg!(any(target_os = "android", target_os = "ios"));
        let expected = if phone {
            Pinning::None
        } else {
            Pinning::Spread
        };
        assert_eq!(Pinning::default(), expected);
        assert_eq!(super::shared(), expected);
    }

    #[test]
    fn environment_values() {
        for off in ["0", "off", "none", " None ", "FALSE"] {
            assert_eq!(parse(off), Some(Pinning::None));
        }
        for on in ["1", "on", "spread", "true"] {
            assert_eq!(parse(on), Some(Pinning::Spread));
        }
        assert_eq!(parse(""), None);
        assert_eq!(parse("maybe"), None);
    }
}
