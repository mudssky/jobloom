// Package relay confines CLI requests to the mounted v1 Ops protocol. A
// Client owns one fixed destination and its own credential, never a browser
// request or a general-purpose reverse proxy.
package relay

import (
	"bytes"
	"context"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

const maxReply = 2 << 20

var bearer = regexp.MustCompile(`^[a-zA-Z0-9._~+/-]+=*$`)

func validToken(v string) bool {
	return v == "" || len(v) <= 8192 && bearer.MatchString(v)
}

func endpoint(raw string) (string, bool) {
	if len(raw) > maxURI || strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, "?#\\") {
		return "", false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.User != nil || u.Hostname() == "" ||
		strings.HasSuffix(u.Host, ":") || strings.Contains(u.Host, "%") {
		return "", false
	}
	if u.Scheme != "https" {
		ip, err := netip.ParseAddr(u.Hostname())
		if u.Scheme != "http" || err != nil || !ip.IsLoopback() {
			return "", false
		}
	}
	if p := u.Port(); p != "" {
		port, err := strconv.ParseUint(p, 10, 16)
		if err != nil || port == 0 {
			return "", false
		}
	}
	prefix := strings.TrimSuffix(u.EscapedPath(), "/")
	if prefix != "" {
		for _, part := range strings.Split(strings.TrimPrefix(prefix, "/"), "/") {
			name, err := url.PathUnescape(part)
			if err != nil || !validID(name) || strings.Contains(name, "%") {
				return "", false
			}
		}
	}
	return u.Scheme + "://" + u.Host + prefix, true
}

// Client appends a validated operation to a single immutable service mount.
type Client struct {
	base, token            string
	reads, writes, replays *http.Transport
}

// String redacts both credentials and internal endpoints.
func (Client) String() string { return "relay.Client{redacted}" }

// GoString keeps Go-syntax diagnostics safe as well.
func (c Client) GoString() string { return c.String() }

// NewClient accepts HTTPS or literal-loopback HTTP only. No environment
// proxies or cookie jars participate in credentialed requests.
func NewClient(baseURL, token string) (*Client, error) {
	base, ok := endpoint(baseURL)
	if !ok || !validToken(token) {
		return nil, jl.ErrInvalidArgument
	}
	reads := &http.Transport{
		DialContext:            (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		TLSHandshakeTimeout:    5 * time.Second,
		ResponseHeaderTimeout:  10 * time.Second,
		IdleConnTimeout:        30 * time.Second,
		MaxIdleConnsPerHost:    4,
		MaxConnsPerHost:        16,
		MaxResponseHeaderBytes: 32 << 10,
		DisableCompression:     true,
	}
	// Never replay a write on a stale pooled socket. Sharing the transport
	// (but not its connections) also bounds concurrent writes per service.
	writes := reads.Clone()
	writes.DisableKeepAlives = true
	// A 100-target confirmation at one start/second legitimately takes
	// 99 seconds before storage latency. Keep ordinary controls short.
	replays := writes.Clone()
	replays.ResponseHeaderTimeout = 2 * time.Minute
	return &Client{base: base, token: token, reads: reads, writes: writes, replays: replays}, nil
}

// Do validates a v1 operation, with one PathEscape per resource ID and
// separate query parameters. Failure returns only a canonical CodedError.
func (c *Client) Do(ctx context.Context, method, path string, query url.Values, body []byte) (int, []byte, error) {
	op, err := lookup(method, path)
	if err != nil {
		return failure(err)
	}
	if op.permission != jl.OpsRead && c.token == "" {
		return failure(jl.ErrUnauthorized)
	}
	return c.send(ctx, op, query, body)
}

func (c *Client) send(ctx context.Context, op operation, query url.Values, raw []byte) (int, []byte, error) {
	body, ok := op.body(raw)
	if !ok || !op.query(query) {
		return failure(jl.ErrInvalidArgument)
	}
	timeout := 15 * time.Second
	method := http.MethodGet
	transport := c.reads
	if op.permission != jl.OpsRead {
		method = http.MethodPost
		transport = c.writes
		if op.key == "jobs/replay" {
			timeout = 2 * time.Minute
			transport = c.replays
		}
	}
	ctx, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	req, err := http.NewRequestWithContext(ctx, method, c.base+op.path, bytes.NewReader(body))
	if err != nil {
		return failure(jl.ErrInvalidArgument)
	}
	req.GetBody = nil
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	// RoundTrip has no redirect policy: exactly one target sees the request.
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return op.unconfirmed()
	}
	defer resp.Body.Close()
	// Older hosts may have only the HTTP router's plain 404. Synthesize a
	// safe capability error without reading or forwarding its diagnostic.
	if op.view == "steps" && resp.StatusCode == http.StatusNotFound {
		return failure(jl.ErrNotFound)
	}
	if resp.ContentLength > maxReply || !jsonContent(resp.Header) || resp.Header.Get("Content-Encoding") != "" {
		return op.unconfirmed()
	}
	payload, err := io.ReadAll(io.LimitReader(resp.Body, maxReply+1))
	if err != nil || len(payload) > maxReply {
		return op.unconfirmed()
	}
	return op.reply(resp.StatusCode, payload, c.token)
}

func jsonContent(h http.Header) bool {
	t, _, err := mime.ParseMediaType(h.Get("Content-Type"))
	return len(h.Values("Content-Type")) == 1 && err == nil && t == "application/json"
}

type problem struct {
	status int
	err    *jl.CodedError
}

// A remote message is never an explanation safe to print or display.
var problems = func() map[string]problem {
	m := make(map[string]problem)
	for _, p := range []problem{
		{400, jl.ErrInvalidArgument}, {401, jl.ErrUnauthorized}, {403, jl.ErrForbidden},
		{404, jl.ErrNotFound}, {409, jl.ErrAlreadyExists}, {409, jl.ErrInvalidTransition},
		{409, jl.ErrFencingMismatch}, {409, jl.ErrScheduleAlreadyRunning}, {429, jl.ErrRateLimited},
		{500, jl.ErrInternal}, {503, jl.ErrBackendUnavailable}, {503, jl.ErrRegistryNotConfigured},
		{503, jl.ErrOutcomeUnknown},
	} {
		m[p.err.Code] = p
	}
	return m
}()

func failure(err *jl.CodedError) (int, []byte, error) {
	return problems[err.Code].status, nil, err
}

func (op operation) unconfirmed() (int, []byte, error) {
	if op.permission != jl.OpsRead {
		return failure(jl.ErrOutcomeUnknown)
	}
	return failure(jl.ErrBackendUnavailable)
}
