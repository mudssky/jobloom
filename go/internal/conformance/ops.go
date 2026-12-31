package conformance

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	jl "github.com/mudssky/jobloom/go"
)

// RunHTTPConformance checks C29 on a handler-free read-only mount.
func RunHTTPConformance(t *testing.T, factory Factory) {
	t.Run("C29", func(t *testing.T) {
		s := &scenario{t, factory(t), t.Context()}
		j := s.enqueue(jl.EnqueueRequest{
			DedupKey: "DEDUP_SENTINEL", ItemKey: "ITEM_SENTINEL",
			Payload: json.RawMessage(`{"text":"INPUT_SENTINEL"}`),
		}).Job
		c := s.claim("a", 1, j.ID)[0]
		_, err := s.Store.Complete(s.ctx, j.ID, c.Attempt.ID, c.Job.FencingToken, json.RawMessage(`{"text":"RESULT_SENTINEL"}`))
		s.check(err)
		h := jl.New(jl.WithBackend(s.Store)).HTTPHandler()
		for _, test := range []struct {
			method, path, key, code string
			status                  int
		}{
			{"GET", "health", "", "", 200},
			{"GET", "jobs?limit=1", "jobs", "", 200},
			{"GET", "jobs/" + j.ID + "/attempts", "attempts", "", 200},
			{"POST", "jobs/" + j.ID + "/cancel", "", "forbidden", 403},
			{"GET", "schedules?limit=5", "", "invalid_argument", 400},
			{"GET", "queues/stats?cursor=x", "", "invalid_argument", 400},
			{"GET", "health?extra=", "", "invalid_argument", 400},
		} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(test.method, "/api/v1/"+test.path, nil))
			s.want(w.Code == test.status, "unexpected status for "+test.path)
			for _, secret := range []string{"INPUT_SENTINEL", "RESULT_SENTINEL", "DEDUP_SENTINEL", "ITEM_SENTINEL",
				"payload_json", "result_json", "active_attempt_id", "locked_by", "locked_until", "item_key", "dedup_key"} {
				s.want(!strings.Contains(w.Body.String(), secret), "private field exposed by "+test.path)
			}
			var body map[string]json.RawMessage
			s.check(json.Unmarshal(w.Body.Bytes(), &body))
			if test.key != "" {
				var rows []struct {
					Token string `json:"fencing_token"`
				}
				s.check(json.Unmarshal(body[test.key], &rows))
				s.want(len(rows) == 1 && rows[0].Token == "1", "wrong row count or wire token")
			}
			if test.code != "" {
				var code string
				s.check(json.Unmarshal(body["code"], &code))
				s.want(code == test.code, "wrong error code for "+test.path)
			}
		}
		s.want(s.job(j.ID).Status == jl.JobStatusCompleted, "read-only mount modified job")
	})
}
