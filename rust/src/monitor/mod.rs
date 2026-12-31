//! Opt-in, process-local runtime measurements. Neither enabling this monitor
//! nor collecting a snapshot starts a listener, poller or outbound connection.
//! See [the optional v1 profile](https://github.com/mudssky/jobloom/blob/main/spec/v1/observability.md).

mod metrics;
#[cfg(feature = "webhook")]
mod webhook;

pub(crate) use metrics::Registry;
#[cfg(feature = "webhook")]
pub use webhook::{DeliveryStatus, Webhook, WebhookOptions};

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use serde_json::Value;

use crate::{Job, JobLoom, Result};

type Redactor = dyn Fn(Value) -> Result<Option<Value>> + Send + Sync;

/// Explicit monitoring handle. Clones and repeated `JobLoom::monitor()` calls
/// share the runtime counters, not a process-global registry.
#[derive(Clone)]
pub struct Monitor {
    pub(crate) loom: JobLoom,
    registry: Arc<Registry>,
    redactor: Option<Arc<Redactor>>,
}

impl JobLoom {
    /// Begin recording this runtime's claim and settlement samples. Call before
    /// starting workers; direct calls to a backend are not runtime events.
    pub fn monitor(&self) -> Monitor {
        Monitor {
            loom: self.clone(),
            registry: self.runtime.registry.get_or_init(Arc::default).clone(),
            redactor: None,
        }
    }
}

impl Monitor {
    /// Attach a host-owned filter for explicit private diagnostics only. This
    /// handle's filter is never invoked by HTTP, event or webhook processing.
    #[must_use]
    pub fn with_payload_redactor(
        mut self,
        redactor: impl Fn(Value) -> Result<Option<Value>> + Send + Sync + 'static,
    ) -> Self {
        self.redactor = Some(Arc::new(redactor));
        self
    }

    /// Run the private filter on a detached payload. No filter, a rejected
    /// value, an error or an unwind all suppress the value; never return the
    /// original as a fallback. The caller must not publish the result.
    pub fn private_payload(&self, job: &Job) -> Option<Value> {
        let redact = self.redactor.as_ref()?;
        catch_unwind(AssertUnwindSafe(|| redact(job.payload_json.clone())))
            .ok()?
            .ok()?
    }
}
