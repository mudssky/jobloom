package opswire

import (
	"encoding/json"
	"net/url"
	"regexp"
	"strconv"
	"time"
	"unicode/utf8"
)

// PauseTarget names one explicit scope. Empty JobType means omitted only.
type PauseTarget struct {
	Queue   string `json:"queue"`
	JobType string `json:"job_type,omitempty"`
}

// DecodePauseTarget rejects an explicit empty type, null or unknown property.
func DecodePauseTarget(raw []byte) (PauseTarget, bool) {
	o, ok := ParseObject(raw)
	queue, _ := o["queue"].(string)
	typ, _ := o["job_type"].(string)
	_, typed := o["job_type"]
	if !ok || !ValidText(queue) || typed && (!ValidText(typ) || len(o) != 2) || !typed && len(o) != 1 {
		return PauseTarget{}, false
	}
	return PauseTarget{Queue: queue, JobType: typ}, true
}

// ReplayTarget is an exact nonnegative int64 proof on the wire.
type ReplayTarget struct {
	ID    string `json:"id"`
	Token int64  `json:"fencing_token,string"`
}

// ReplayAction is the only accepted envelope for a guarded selection.
type ReplayAction struct {
	Targets      []ReplayTarget `json:"targets"`
	MaxPerSecond int            `json:"max_per_second,omitempty"`
}

func bounded(o object, name string, maximum int64) (int, bool) {
	v, present := o[name]
	if !present {
		return 0, true
	}
	n, ok := v.(json.Number)
	i, err := n.Int64()
	return int(i), ok && err == nil && i >= 1 && i <= maximum
}

// DecodeReplay validates the whole selection and the exact decimal spelling
// of every token before a controller can perform the first write.
func DecodeReplay(raw []byte) (ReplayAction, bool) {
	var action ReplayAction
	o, ok := ParseObject(raw)
	if !ok {
		return action, false
	}
	limit, ok := bounded(o, "max_per_second", 100)
	delete(o, "max_per_second")
	rows, array := o["targets"].([]any)
	if !ok || !array || len(o) != 1 || len(rows) < 1 || len(rows) > 100 {
		return action, false
	}
	action.MaxPerSecond = limit
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		item, _ := row.(object)
		id, _ := item["id"].(string)
		text, _ := item["fencing_token"].(string)
		n, err := strconv.ParseInt(text, 10, 64)
		if len(item) != 2 || !ValidID(id) || utf8.RuneCountInString(id) > 255 || seen[id] || err != nil || n < 0 || strconv.FormatInt(n, 10) != text {
			return ReplayAction{}, false
		}
		seen[id] = true
		action.Targets = append(action.Targets, ReplayTarget{ID: id, Token: n})
	}
	return action, true
}

// ExpireAction selects at most 64 waiting Jobs. Omission selects 16.
type ExpireAction struct {
	Limit int `json:"limit,omitempty"`
}

// DecodeExpire validates the bounded expiry command. No purge options exist.
func DecodeExpire(raw []byte) (ExpireAction, bool) {
	o, ok := ParseObject(raw)
	limit, valid := bounded(o, "limit", 64)
	delete(o, "limit")
	return ExpireAction{Limit: limit}, ok && valid && len(o) == 0
}

var machineCode = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)

// DeadWindow validates the time bounds and machine-code syntax common to
// the service and relay. The service additionally enforces its label policy.
func DeadWindow(v url.Values) (from, before *time.Time, ok bool) {
	if code := v.Get("error_code"); code != "" && !machineCode.MatchString(code) {
		return nil, nil, false
	}
	parse := func(key string) (*time.Time, bool) {
		s := v.Get(key)
		if s == "" {
			return nil, true
		}
		t, err := time.Parse("2006-01-02T15:04:05.000Z", s)
		return &t, err == nil && ValidInstant(t) && t.Format("2006-01-02T15:04:05.000Z") == s
	}
	from, a := parse("finished_from")
	before, b := parse("finished_before")
	return from, before, a && b && (from == nil || before == nil || from.Before(*before))
}
