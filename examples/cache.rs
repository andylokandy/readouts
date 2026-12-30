use readouts::Counter;
use readouts::Metrics;

#[derive(Clone, Default)]
struct CacheStats {
    hits: Counter,
    misses: Counter,
    entries: usize,
}

fn main() {
    let mut stats = Metrics::<CacheStats>::default();
    let report = |stats: &Metrics<CacheStats>| {
        let reading = stats.collect();
        println!("entries={}", reading.current.entries);
        if let Some(interval) = reading.interval() {
            println!(
                "elapsed={:?} hits={} misses={}",
                interval.elapsed,
                interval.delta(|s| &s.hits),
                interval.delta(|s| &s.misses),
            );
        }
    };

    report(&stats);
    stats.misses.inc();
    stats.entries += 1;
    stats.hits.add(2);
    report(&stats);
}
