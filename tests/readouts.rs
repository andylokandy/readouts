use std::sync::Arc;
use std::thread;
use std::time::Instant;

use readouts::Counter;
use readouts::Sampler;

#[derive(Clone, Default)]
struct CacheStats {
    hits: Counter,
    misses: Counter,
    bytes: u64,
    entries: usize,
}

#[test]
fn one_sample_captures_counters_and_current_state() {
    let mut stats = CacheStats {
        bytes: 120,
        entries: 5,
        ..CacheStats::default()
    };
    stats.hits.add(30);
    let mut sampler = Sampler::new();
    let start = Instant::now();
    assert!(sampler.sample(&stats).is_none());
    let after_first = Instant::now();

    stats.hits.add(7);
    stats.misses.add(2);
    stats.bytes += 28;
    stats.entries = 3;
    let before_second = Instant::now();
    let tick = sampler.sample(&stats).unwrap();
    assert_eq!(tick.delta(|s| &s.hits), 7);
    assert_eq!(tick.delta(|s| &s.misses), 2);
    assert_eq!(tick.delta(|s| &s.bytes), 28);
    assert_eq!(tick.previous.entries, 5);
    assert_eq!(tick.current.entries, 3);
    assert!(tick.elapsed >= before_second.duration_since(after_first));
    assert!(tick.elapsed <= start.elapsed());
}

#[test]
fn skipped_reports_advance_only_their_own_sampler() {
    static COUNT: Counter = Counter::new();

    COUNT.add(u64::MAX - 3);
    let mut fast = Sampler::new();
    let mut slow = Sampler::new();
    assert!(fast.sample(&COUNT).is_none());
    assert!(slow.sample(&COUNT).is_none());

    COUNT.add(7);
    let _ = fast.sample(&COUNT);
    COUNT.add(2);

    assert_eq!(fast.sample(&COUNT).unwrap().delta(|n| n), 2);
    assert_eq!(slow.sample(&COUNT).unwrap().delta(|n| n), 9);
}

#[test]
fn writes_after_sampling_belong_to_the_next_interval() {
    let stats = Arc::new(CacheStats::default());
    stats.hits.add(u64::MAX - 1);
    let mut sampler = Sampler::new();
    let _ = sampler.sample(stats.as_ref());
    stats.hits.inc();
    let tick = sampler.sample(stats.as_ref()).unwrap();
    assert_eq!(tick.delta(|s| &s.hits), 1);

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

    assert_eq!(tick.delta(|s| &s.hits), 1);
    let copy = tick.current.clone();
    copy.hits.inc();
    assert_eq!(copy.hits.get(), 0);
    assert_eq!(stats.hits.get(), 3_999);
    let next = sampler.sample(stats.as_ref()).unwrap();
    assert_eq!(next.delta(|s| &s.hits), 4_000);
}
