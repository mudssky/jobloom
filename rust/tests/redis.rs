//! All tests require an isolated test server. One random prefix per case;
//! no global commands, cleanup scans or reliance on empty server state.
#![cfg(feature = "redis")]
mod support;

use std::sync::Arc;

use jobloom::RedisConfig;
use jobloom::backend::redis::RedisBackend;
use uuid::Uuid;

async fn fixture(_case: &str) -> support::Fixture {
    let config = RedisConfig {
        url: std::env::var("JOBLOOM_TEST_REDIS_URL").expect("set JOBLOOM_TEST_REDIS_URL"),
        key_prefix: format!("jobloom-test-{}", Uuid::new_v4().simple()),
        ..Default::default()
    };
    let store = RedisBackend::connect(config).await.unwrap();
    support::Fixture::new(Arc::new(store), None)
}

support::conformance!(fixture, "requires test Redis");
