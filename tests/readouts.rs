use std::sync::Arc;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

use readouts::Counter;
use readouts::Metrics;
use readouts::Window;

#[derive(Clone, Default)]
struct CacheStats {
    hits: Counter,
    misses: Counter,
    bytes: u64,
    entries: usize,
}

#[test]
fn metrics_capture_counters_and_current_state() {
    let mut stats = Metrics::new(CacheStats {
        bytes: 120,
        entries: 5,
        ..CacheStats::default()
    });
    stats.hits.add(30);
    let start = Instant::now();
    let first = stats.collect();
    let after_first = Instant::now();
    assert_eq!(first.current.entries, 5);
    assert_eq!(first.current.hits.get(), 30);
    assert!(first.interval().is_none());

    first.current.hits.inc();
    stats.hits.add(7);
    stats.misses.add(2);
    stats.bytes += 28;
    stats.entries = 3;
    let before_second = Instant::now();
    let second = stats.collect();
    let interval = second.interval().unwrap();
    assert_eq!(interval.previous.hits.get(), 30);
    assert_eq!(interval.delta(|s| &s.hits), 7);
    assert_eq!(interval.delta(|s| &s.misses), 2);
    assert_eq!(interval.delta(|s| &s.bytes), 28);
    assert_eq!(interval.previous.entries, 5);
    assert_eq!(interval.current.entries, 3);
    assert!(interval.elapsed >= before_second.duration_since(after_first));
    assert!(interval.elapsed <= start.elapsed());
}

#[test]
fn a_reset_only_affects_the_counter_that_decreased() {
    #[derive(Clone)]
    struct Snapshot {
        hits: u64,
        misses: u64,
    }

    let window = Window::new();
    window.collect(|| Snapshot {
        hits: 120,
        misses: 8,
    });
    let reading = window.collect(|| Snapshot {
        hits: 3,
        misses: 10,
    });
    let reset = reading.interval().unwrap();
    assert_eq!(reset.delta(|s| &s.hits), 3);
    assert_eq!(reset.delta(|s| &s.misses), 2);

    let reading = window.collect(|| Snapshot { hits: 8, misses: 0 });
    let next = reading.interval().unwrap();
    assert_eq!(next.delta(|s| &s.hits), 5);
    assert_eq!(next.delta(|s| &s.misses), 0);
}

#[test]
fn windows_handle_a_wrapped_total_as_a_reset_independently() {
    #[derive(Clone)]
    struct Snapshot {
        count: u64,
    }

    static COUNT: Counter = Counter::new();
    let snapshot = || Snapshot { count: COUNT.get() };

    COUNT.add(u64::MAX - 3);
    let fast = Window::new();
    let slow = Window::default();
    assert!(fast.collect(snapshot).interval().is_none());
    assert!(slow.collect(snapshot).interval().is_none());

    COUNT.add(7);
    fast.collect(snapshot);
    COUNT.add(2);

    let fast = fast.collect(snapshot);
    let slow = slow.collect(snapshot);
    assert_eq!(fast.interval().unwrap().delta(|s| &s.count), 2);
    assert_eq!(slow.interval().unwrap().delta(|s| &s.count), 5);
}

#[test]
fn failed_reads_leave_the_last_successful_snapshot_intact() {
    let window = Window::new();
    let mut readings = [Err("offline"), Ok(30_u64), Err("timeout"), Ok(37), Ok(41)].into_iter();
    let mut collect = || window.try_collect(|| readings.next().unwrap());

    assert_eq!(collect().unwrap_err(), "offline");
    let first = collect().unwrap();
    assert_eq!(first.current, 30);
    assert!(first.interval().is_none());
    let after_first = Instant::now();
    assert_eq!(collect().unwrap_err(), "timeout");
    let before_next = Instant::now();
    let next = collect().unwrap();
    let interval = next.interval().unwrap();
    assert!(interval.elapsed >= before_next.duration_since(after_first));
    assert_eq!(interval.delta(|value| value), 7);
    let last = collect().unwrap();
    assert_eq!(last.interval().unwrap().delta(|value| value), 4);
}

#[test]
fn concurrent_readers_take_snapshots_in_window_order() {
    let source = Counter::new();
    let window = Window::new();
    assert!(window.collect(|| source.get()).interval().is_none());
    let start = Barrier::new(4);
    thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                start.wait();
                for _ in 0..500 {
                    let reading = window.collect(|| {
                        source.inc();
                        thread::yield_now();
                        source.get()
                    });
                    assert_eq!(reading.interval().unwrap().delta(|n| n), 1);
                }
            });
        }
    });
}

#[test]
fn writes_after_collection_belong_to_the_next_interval() {
    let stats = Arc::new(Metrics::<CacheStats>::default());
    stats.collect();
    stats.hits.inc();
    let reading = stats.collect();
    let interval = reading.interval().unwrap();
    assert_eq!(interval.delta(|s| &s.hits), 1);

    thread::scope(|scope| {
        for _ in 0..4 {
            let writer = Arc::clone(&stats);
            scope.spawn(move || {
                for _ in 0..1_000 {
                    writer.hits.inc();
                }
            });
        }
    });

    assert_eq!(interval.delta(|s| &s.hits), 1);
    interval.current.hits.inc();
    assert_eq!(interval.current.hits.get(), 2);
    assert_eq!(stats.hits.get(), 4_001);
    let next = stats.collect();
    assert_eq!(next.interval().unwrap().delta(|s| &s.hits), 4_000);
}

#[test]
fn concurrent_collections_count_each_write_once() {
    let stats = Metrics::<CacheStats>::default();
    stats.collect();
    let start = Barrier::new(4);
    thread::scope(|scope| {
        let workers: [_; 4] = std::array::from_fn(|_| {
            scope.spawn(|| {
                start.wait();
                let mut total = 0;
                for _ in 0..1_000 {
                    stats.hits.inc();
                    let reading = stats.collect();
                    let hits = reading.interval().unwrap().delta(|s| &s.hits);
                    assert!(hits <= 4);
                    total += hits;
                }
                total
            })
        });
        let total: u64 = workers.into_iter().map(|w| w.join().unwrap()).sum();
        assert_eq!(total, 4_000);
    });
}
