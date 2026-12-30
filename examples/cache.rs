use readouts::Counter;
use readouts::Sampler;

#[derive(Clone, Default)]
struct CacheStats {
    hits: Counter,
    misses: Counter,
    entries: usize,
}

fn main() {
    let mut stats = CacheStats::default();
    let mut sampler = Sampler::new();
    let _ = sampler.sample(&stats);

    stats.misses.inc();
    stats.entries += 1;
    stats.hits.add(2);

    if let Some(tick) = sampler.sample(&stats) {
        println!(
            "elapsed={:?} hits={} misses={} entries={}",
            tick.elapsed,
            tick.delta(|s| &s.hits),
            tick.delta(|s| &s.misses),
            tick.current.entries,
        );
    }
}
