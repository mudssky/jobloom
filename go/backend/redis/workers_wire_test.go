package redis

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func TestWorkerAndResourceLimitWireDecoding(t *testing.T) {
	// Verify Worker wire format emitted by dispatch.lua.
	workerRaw := []byte(`{
		"worker_id":"worker_py",
		"service_name":"ingest",
		"queues_json":"[\"bulk\",\"default\"]",
		"job_types_json":"[\"crawl.a\"]",
		"concurrency":4,
		"metadata_json":"{\"lang\":\"python\"}",
		"status":"online",
		"started_at":1767225600000,
		"last_heartbeat_at":1767225600500,
		"expires_at":1767225630500,
		"updated_at":1767225600500
	}`)
	var w row[jl.Worker]
	if err := json.Unmarshal(workerRaw, &w); err != nil {
		t.Fatalf("unmarshal worker: %v", err)
	}
	if w.value.WorkerID != "worker_py" || w.value.ServiceName != "ingest" || w.value.Concurrency != 4 ||
		w.value.Status != jl.WorkerStatusOnline || !slices.Equal(w.value.Queues, []string{"bulk", "default"}) ||
		!slices.Equal(w.value.JobTypes, []string{"crawl.a"}) || string(w.value.Metadata) != `{"lang":"python"}` ||
		w.value.StartedAt.UnixMilli() != 1767225600000 || w.value.ExpiresAt.UnixMilli() != 1767225630500 {
		t.Fatalf("unexpected decoded worker: %+v", w.value)
	}

	// Verify ResourceLimit wire format emitted by dispatch.lua.
	rlRaw := []byte(`{
		"resource_key":"site:paced",
		"max_concurrency":2,
		"min_interval_ms":5000,
		"next_allowed_at":1767225605000,
		"updated_at":1767225600000
	}`)
	var rl row[jl.ResourceLimit]
	if err := json.Unmarshal(rlRaw, &rl); err != nil {
		t.Fatalf("unmarshal resource limit: %v", err)
	}
	if rl.value.ResourceKey != "site:paced" || rl.value.MaxConcurrency == nil || *rl.value.MaxConcurrency != 2 ||
		rl.value.MinInterval == nil || *rl.value.MinInterval != 5*time.Second ||
		rl.value.NextAllowedAt == nil || rl.value.NextAllowedAt.UnixMilli() != 1767225605000 {
		t.Fatalf("unexpected decoded resource limit: %+v", rl.value)
	}

	// Verify Job concurrency_key wire decoding.
	jobRaw := []byte(`{
		"id":"job_1",
		"queue":"default",
		"job_type":"fetch",
		"concurrency_key":"site:a",
		"priority":10,
		"status":"pending",
		"payload_json":"{}",
		"attempts":0,
		"max_attempts":3,
		"fencing_token":"0",
		"run_at":1767225600000,
		"created_at":1767225600000,
		"updated_at":1767225600000
	}`)
	var j row[jl.Job]
	if err := json.Unmarshal(jobRaw, &j); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if j.value.ConcurrencyKey != "site:a" {
		t.Fatalf("expected concurrency_key site:a, got %q", j.value.ConcurrencyKey)
	}

	// Verify readOperation classification for EVAL_RO.
	for _, op := range []string{"list_workers", "get_resource_limit", "list_resource_limits"} {
		if !readOperation(op) {
			t.Fatalf("%s must be classified as readOperation", op)
		}
	}
	for _, op := range []string{"upsert_worker", "heartbeat_worker", "deregister_worker", "upsert_resource_limit", "delete_resource_limit"} {
		if readOperation(op) {
			t.Fatalf("%s must not be classified as readOperation", op)
		}
	}
}
