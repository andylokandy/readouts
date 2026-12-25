use std::sync::Arc;
use std::time::Duration;

use readouts::Counter;
use readouts::Delta;
use readouts::Gauge;
use readouts::Scheduler;
use readouts::every;
use readouts::every_on;
use tokio::runtime::Builder;
use tokio::sync::mpsc;
use tokio::time;

#[test]
fn a_delta_can_start_from_zero_or_the_current_count_and_handle_wraparound() {
    let count = Counter::new();
    count.add(u64::MAX - 1);
    let mut from_start = Delta::new();
    let mut from_now = Delta::from_counter(&count);
    assert_eq!(from_start.sample(&count), u64::MAX - 1);
    assert_eq!(from_now.sample(&count), 0);
    count.add(3);
    assert_eq!(from_start.sample(&count), 3);
    assert_eq!(from_now.sample(&count), 3);
    assert_eq!(from_start.sample(&count), 0);
}

#[test]
fn an_explicit_runtime_works_outside_a_tokio_context() {
    let period = Duration::from_secs(1);
    assert!(every(period, |_| {}).is_err());
    assert!(Scheduler::spawn(period).is_err());

    let runtime = Builder::new_current_thread().enable_time().build().unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let task = every_on(runtime.handle(), period, move |tick| {
        tx.send(tick).unwrap();
    })
    .unwrap();
    runtime.block_on(task.shutdown()).unwrap();
    let tick = rx.try_recv().unwrap();
    assert!(tick.is_final);
    assert_eq!(tick.sequence, 1);
    assert!(rx.is_closed());
}

#[tokio::test(start_paused = true)]
async fn invalid_periods_are_rejected_before_spawning() {
    for period in [Duration::ZERO, Duration::MAX] {
        assert!(every(period, |_| {}).is_err());
        assert!(Scheduler::spawn(period).is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_collects_the_last_partial_interval() {
    let hits = Arc::new(Counter::new());
    hits.add(5);
    let entries = Arc::new(Gauge::new(10));
    let mut delta = Delta::from_counter(&hits);
    let total = hits.clone();
    let size = entries.clone();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let period = Duration::from_secs(2);
    let task = every(period, move |tick| {
        tx.send((tick, total.get(), delta.sample(&total), size.get()))
            .unwrap();
    })
    .unwrap();
    hits.add(10);
    entries.dec();
    let (first, total, delta, size) = rx.recv().await.unwrap();
    assert_eq!((total, delta, size), (15, 10, 9));
    assert_eq!(first.sequence, 1);
    assert_eq!(first.elapsed, period);
    assert_eq!(first.since_start, first.elapsed);
    assert!(!first.is_final);

    hits.inc();
    entries.set(12);
    let remainder = Duration::from_millis(500);
    time::advance(remainder).await;
    task.shutdown().await.unwrap();
    let (last, total, delta, size) = rx.recv().await.unwrap();
    assert_eq!((total, delta, size), (16, 1, 12));
    assert_eq!(last.sequence, 2);
    assert_eq!(last.elapsed, remainder);
    assert_eq!(last.since_start, period + remainder);
    assert!(last.is_final);
    assert!(rx.recv().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_delayed_tick_skips_missed_intervals() {
    let period = Duration::from_secs(1);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let task = every(period, move |tick| tx.send(tick).unwrap()).unwrap();
    assert_eq!(rx.recv().await.unwrap().sequence, 1);
    time::advance(4 * period).await;
    let delayed = rx.recv().await.unwrap();
    assert_eq!(delayed.elapsed, 4 * period);
    let next = rx.recv().await.unwrap();
    assert_eq!(next.sequence, 3);
    assert_eq!(next.elapsed, period);
    task.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn dropping_a_task_skips_the_final_capture() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let task = every(Duration::from_secs(1), move |tick| tx.send(tick).unwrap()).unwrap();
    drop(task);
    assert!(rx.recv().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn dropping_a_component_or_guard_ends_its_registration() {
    let scheduler = Scheduler::spawn(Duration::from_secs(2)).unwrap();
    let ops = Arc::new(Counter::new());
    ops.add(42);
    let (tx, mut counts) = mpsc::unbounded_channel();
    scheduler.register_weak(Arc::downgrade(&ops), move |counter, _| {
        tx.send(counter.get()).unwrap();
    });
    let (tx, mut ticks) = mpsc::unbounded_channel();
    let guard = scheduler.handle().register_fn(move |tick| {
        tx.send(tick.sequence).unwrap();
    });
    assert_eq!(counts.recv().await, Some(42));
    assert_eq!(ticks.recv().await, Some(1));

    drop(ops);
    assert_eq!(ticks.recv().await, Some(2));
    assert!(counts.recv().await.is_none());
    drop(guard);
    scheduler.shutdown().await.unwrap();
    assert!(ticks.recv().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_callback_can_register_another_callback_for_the_next_tick() {
    let scheduler = Scheduler::spawn(Duration::from_secs(1)).unwrap();
    let handle = scheduler.handle();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut child = None;
    let _parent = scheduler.register_fn(move |_| {
        child.get_or_insert_with(|| {
            let tx = tx.clone();
            handle.register_fn(move |tick| tx.send(tick.sequence).unwrap())
        });
    });
    assert_eq!(rx.recv().await, Some(2));
    scheduler.shutdown().await.unwrap();
    assert_eq!(rx.recv().await, Some(3));
    assert!(rx.recv().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn shutdown_reports_a_failed_capture_task() {
    let task = every(Duration::from_secs(1), |_| panic!("capture failed")).unwrap();
    let error = task.shutdown().await.unwrap_err();
    assert!(error.message().contains("capture failed"));
}
