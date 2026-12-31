mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use chrono::DateTime;
use jobloom::MemoryBackend;

async fn fixture(_case: &str) -> support::Fixture {
    let clock = Arc::new(AtomicI64::new(1_767_225_600_000));
    let stored = clock.clone();
    let backend = MemoryBackend::with_clock(move || {
        DateTime::from_timestamp_millis(stored.load(Ordering::SeqCst)).unwrap()
    });
    support::Fixture::new(Arc::new(backend), Some(clock))
}

support::conformance!(fixture);
