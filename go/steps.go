package jobloom

import (
	"context"
	"encoding/json"
	"reflect"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/mudssky/jobloom/go/internal/stepwire"
)

// StepProof pins a checkpoint to the originally claimed execution.
type StepProof struct {
	JobID        string
	AttemptID    string
	FencingToken int64
}

// StepProof returns the owner tuple to retain before handing work to user code.
func (c ClaimedJob) StepProof() StepProof {
	return StepProof{JobID: c.Job.ID, AttemptID: c.Attempt.ID, FencingToken: c.Job.FencingToken}
}

// StepStore is the optional owner-only capability. LoadStep returns nil on
// a confirmed miss and non-nil JSON (including "null") on a hit. CommitStep
// takes the exact JSON text and an optional label (empty means absent).
type StepStore interface {
	LoadStep(ctx context.Context, proof StepProof, key string) (json.RawMessage, error)
	CommitStep(ctx context.Context, proof StepProof, key string, result json.RawMessage, label string) error
}

// StepReader is the separate, read-only timeline capability.
type StepReader interface {
	ListJobSteps(ctx context.Context, id string) (JobSteps, error)
}

// ListJobSteps reads the timeline without loading any registered handler.
func (l *Loom) ListJobSteps(ctx context.Context, id string) (JobSteps, error) {
	reader, ok := l.backend.(StepReader)
	if !ok {
		return JobSteps{}, ErrBackendUnavailable
	}
	return reader.ListJobSteps(ctx, id)
}

// JobSteps distinguishes a missing Job from a Job with an empty archive.
type JobSteps struct {
	JobID   string
	Present bool
	Steps   []JobStep
}

// JobStep omits both private key and result. A non-empty label must still
// pass the service's public allowlist before presentation.
type JobStep struct {
	Ordinal          int
	Label            string
	SizeBytes        int
	CommittedAttempt int64
	CommittedAt      time.Time
	ReusedAttempt    int64
	ReusedAt         *time.Time
}

// ValidStepLabel checks an optional storage label independently of its key.
func ValidStepLabel(key, label string) bool {
	return label == "" || label != key && validPhase(label)
}

// Only errors from the owner adapter carry this marker. A callback may
// legitimately return the same public code as part of its business policy.
type stepStorageError struct{ error }

func (e *stepStorageError) Unwrap() error { return e.error }

type stepContextKey struct{}
type stepScope struct {
	lifetime context.Context
	store    StepStore
	proof    StepProof
	active   sync.Map
}

func (s *stepScope) check(ctx context.Context) error {
	if err := s.lifetime.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

// Step returns a fresh decoding on a hit. Only a confirmed miss calls fn.
// Use a new versioned key when changing inputs or output type. The optional
// reviewed label is never inferred from the private key. External effects
// before a successful commit still require business-level idempotency.
// Return an unhandled error to the worker: a full or conflicting archive
// fails permanently, whereas a failed lookup or lost reply cannot settle it.
func Step[T any](ctx context.Context, key string, fn func(context.Context) (T, error), label ...string) (T, error) {
	var zero T
	if ctx == nil || fn == nil || !stepwire.ValidKey(key) || len(label) > 1 {
		return zero, ErrInvalidArgument
	}
	var name string
	if len(label) != 0 {
		name = label[0]
		if !ValidStepLabel(key, name) || name == "" {
			return zero, ErrInvalidArgument
		}
	}
	s, ok := ctx.Value(stepContextKey{}).(*stepScope)
	if !ok {
		return zero, ErrInvalidTransition
	}
	if err := s.check(ctx); err != nil {
		return zero, err
	}
	if s.store == nil {
		return zero, &stepStorageError{ErrBackendUnavailable}
	}
	if _, busy := s.active.LoadOrStore(key, struct{}{}); busy {
		return zero, ErrInvalidTransition
	}
	defer s.active.Delete(key)

	// WithoutCancel and custom child contexts must not let an in-flight
	// operation outlive the original handler while it waits for a lock.
	if ctx.Done() != s.lifetime.Done() {
		child, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(s.lifetime, cancel)
		defer func() { stop(); cancel() }()
		ctx = child
	}

	raw, err := s.store.LoadStep(ctx, s.proof, key)
	if err != nil {
		return zero, &stepStorageError{err}
	}
	if err := s.check(ctx); err != nil {
		return zero, err
	}
	if raw != nil {
		result, ok := decodeStep[T](raw)
		if !ok {
			return zero, &stepStorageError{ErrInvalidTransition}
		}
		return result, nil
	}
	result, err := fn(ctx)
	if err != nil {
		return zero, err
	}
	if err := s.check(ctx); err != nil {
		return zero, err
	}
	budget := stepwire.MaxBytes
	if !portableInput(reflect.ValueOf(result), 0, &budget) {
		return zero, ErrInvalidArgument
	}
	raw, err = json.Marshal(result)
	if err != nil || !stepwire.ValidResult(raw) {
		return zero, ErrInvalidArgument
	}
	if err := s.check(ctx); err != nil {
		return zero, err
	}
	if err := s.store.CommitStep(ctx, s.proof, key, raw, name); err != nil {
		if IsCode(err, ErrInvalidTransition.Code) {
			return zero, PermanentWithCode(ErrInvalidTransition.Code, err)
		}
		return zero, &stepStorageError{err}
	}
	return result, nil
}

// Go accepts null into scalars, ignores unknown struct fields and truncates
// fixed arrays. Compare the JSON meaning after a typed round trip so none of
// those conversions silently change an archived result on reuse.
func decodeStep[T any](raw []byte) (T, bool) {
	var result T
	if !stepwire.ValidResult(raw) || json.Unmarshal(raw, &result) != nil {
		return result, false
	}
	encoded, err := json.Marshal(result)
	var original, decoded any
	return result, err == nil && json.Unmarshal(raw, &original) == nil && json.Unmarshal(encoded, &decoded) == nil && reflect.DeepEqual(original, decoded)
}

// Marshal replaces invalid UTF-8 and stringifies non-string map keys.
// Check these before encoding; the wire validator enforces actual depth.
// Limit unfolded nodes as well as recursion: a small shared subgraph can
// otherwise trigger exponential allocation long before the wire size check.
// References do not add JSON nodes, and raw bytes form one embedded value.
func portableInput(v reflect.Value, depth int, budget *int) bool {
	if depth > 64 {
		return false
	}
	if v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer {
		if !v.IsNil() {
			return portableInput(v.Elem(), depth+1, budget)
		}
	}
	*budget--
	if *budget < 0 {
		return false
	}
	if v.IsValid() && v.Type() == reflect.TypeFor[json.RawMessage]() {
		*budget -= max(0, v.Len()-1)
		return *budget >= 0 && stepwire.ValidResult(v.Bytes())
	}
	switch v.Kind() {
	case reflect.String:
		*budget -= max(0, v.Len()-1)
		return *budget >= 0 && utf8.ValidString(v.String()) && (v.Type() != reflect.TypeFor[json.Number]() || v.Len() != 0)
	case reflect.Func, reflect.Chan, reflect.Complex64, reflect.Complex128, reflect.UnsafePointer:
		return false
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			return false
		}
		for it := v.MapRange(); it.Next(); {
			*budget -= it.Key().Len()
			if *budget < 0 || !utf8.ValidString(it.Key().String()) || !portableInput(it.Value(), depth+1, budget) {
				return false
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			if !portableInput(v.Index(i), depth+1, budget) {
				return false
			}
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			field := v.Type().Field(i)
			if field.IsExported() && field.Tag.Get("json") != "-" && !portableInput(v.Field(i), depth+1, budget) {
				return false
			}
		}
	}
	return true
}
