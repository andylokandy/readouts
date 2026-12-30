// Copyright 2026 MonoTelemetry Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![forbid(unsafe_code)]

use std::convert::Infallible;
use std::fmt;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::LazyLock;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;
use std::time::Instant;

static SHARD_COUNT: LazyLock<usize> =
    LazyLock::new(|| thread::available_parallelism().map_or(1, |n| n.get()));

#[repr(align(64))]
struct Shard(AtomicU64);

pub struct Counter {
    base: u64,
    shards: OnceLock<Box<[Shard]>>,
}

impl Default for Counter {
    fn default() -> Self {
        Self::new()
    }
}

impl Counter {
    pub const fn new() -> Self {
        Self {
            base: 0,
            shards: OnceLock::new(),
        }
    }

    #[inline]
    pub fn inc(&self) {
        self.add(1);
    }

    #[inline]
    pub fn add(&self, n: u64) {
        if n == 0 {
            return;
        }

        thread_local! {
            static SLOT: usize = {
                static NEXT: AtomicUsize = AtomicUsize::new(0);
                NEXT.fetch_add(1, Ordering::Relaxed) % *SHARD_COUNT
            };
        }
        let shards = self.shards.get_or_init(|| {
            (0..*SHARD_COUNT)
                .map(|_| Shard(AtomicU64::new(0)))
                .collect()
        });
        SLOT.with(|&slot| shards[slot].0.fetch_add(n, Ordering::Relaxed));
    }

    pub fn get(&self) -> u64 {
        let Some(shards) = self.shards.get() else {
            return self.base;
        };
        shards.iter().fold(self.base, |sum, shard| {
            sum.wrapping_add(shard.0.load(Ordering::Relaxed))
        })
    }
}

impl Clone for Counter {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            base: self.get(),
            ..Self::new()
        }
    }
}

impl From<Counter> for u64 {
    #[inline]
    fn from(counter: Counter) -> Self {
        counter.get()
    }
}

impl fmt::Debug for Counter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Counter").field(&self.get()).finish()
    }
}

#[derive(Debug, Default)]
pub struct Metrics<T> {
    stats: T,
    window: Window<T>,
}

impl<T> Metrics<T> {
    pub const fn new(stats: T) -> Self {
        Self {
            stats,
            window: Window::new(),
        }
    }

    pub fn collect(&self) -> Readout<T>
    where
        T: Clone,
    {
        self.window.collect(|| self.stats.clone())
    }
}

impl<T> Deref for Metrics<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.stats
    }
}

impl<T> DerefMut for Metrics<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.stats
    }
}

#[derive(Debug)]
pub struct Window<T> {
    last: Mutex<Option<(Instant, T)>>,
}

impl<T> Default for Window<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Window<T> {
    pub const fn new() -> Self {
        Self {
            last: Mutex::new(None),
        }
    }
}

impl<T: Clone> Window<T> {
    pub fn collect(&self, snapshot: impl FnOnce() -> T) -> Readout<T> {
        let Ok(readout) = self.try_collect::<Infallible>(|| Ok(snapshot()));
        readout
    }

    pub fn try_collect<E>(&self, snapshot: impl FnOnce() -> Result<T, E>) -> Result<Readout<T>, E> {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        let current = snapshot()?;
        let now = Instant::now();
        let previous = last.replace((now, current.clone()));
        Ok(Readout {
            current,
            previous: previous.map(|(at, value)| (now.duration_since(at), value)),
        })
    }
}

#[derive(Debug)]
pub struct Readout<T> {
    pub current: T,
    previous: Option<(Duration, T)>,
}

impl<T> Readout<T> {
    pub fn interval(&self) -> Option<Interval<'_, T>> {
        let (elapsed, previous) = self.previous.as_ref()?;
        Some(Interval {
            elapsed: *elapsed,
            previous,
            current: &self.current,
        })
    }
}

#[derive(Debug)]
pub struct Interval<'a, T> {
    pub elapsed: Duration,
    pub previous: &'a T,
    pub current: &'a T,
}

impl<T> Interval<'_, T> {
    pub fn delta<V: Clone + Into<u64>>(&self, field: impl Fn(&T) -> &V) -> u64 {
        let current = field(self.current).clone().into();
        let previous = field(self.previous).clone().into();
        current.checked_sub(previous).unwrap_or(current)
    }
}
