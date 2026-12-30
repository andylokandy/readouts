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

use std::fmt;
use std::sync::LazyLock;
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

#[derive(Debug)]
pub struct Sampler<T> {
    last: Option<(Instant, T)>,
}

impl<T> Default for Sampler<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Sampler<T> {
    pub const fn new() -> Self {
        Self { last: None }
    }

    pub fn sample(&mut self, stats: &T) -> Option<Tick<'_, T>>
    where
        T: Clone,
    {
        let value = stats.clone();
        let last = self.last.take();
        let (now, current) = self.last.insert((Instant::now(), value));
        let (at, previous) = last?;
        Some(Tick {
            elapsed: now.duration_since(at),
            previous,
            current,
        })
    }
}

#[derive(Debug)]
pub struct Tick<'a, T> {
    pub elapsed: Duration,
    pub previous: T,
    pub current: &'a T,
}

impl<T> Tick<'_, T> {
    pub fn delta<V: Clone + Into<u64>>(&self, field: impl Fn(&T) -> &V) -> u64 {
        let current = field(self.current).clone().into();
        let previous = field(&self.previous).clone().into();
        current.wrapping_sub(previous)
    }
}
