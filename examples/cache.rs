use std::sync::Arc;
use std::time::Duration;

use readouts::Counter;
use readouts::Delta;
use readouts::Gauge;

#[derive(Default)]
struct Cache {
    hits: Counter,
    misses: Counter,
    entries: Gauge,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), readouts::Error> {
    let cache = Arc::new(Cache::default());
    let stats = cache.clone();
    let mut hits = Delta::new();
    let task = readouts::every(Duration::from_millis(100), move |tick| {
        println!(
            "tick={} hits={} new_hits={} misses={} entries={} final={}",
            tick.sequence,
            stats.hits.get(),
            hits.sample(&stats.hits),
            stats.misses.get(),
            stats.entries.get(),
            tick.is_final,
        );
    })?;

    cache.misses.inc();
    cache.entries.inc();
    cache.hits.add(2);
    tokio::time::sleep(Duration::from_millis(150)).await;
    cache.hits.inc();
    task.shutdown().await
}
