package redis

import (
	"bufio"
	"encoding/json"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A per-test TCP fault injector. It never changes Redis configuration or
// touches the peer's connection. Only our own loopback sockets are closed.
type faultProxy struct {
	listener net.Listener
	upstream string
	wg       sync.WaitGroup

	mu      sync.Mutex
	online  bool
	clients map[net.Conn]struct{}

	dropDispatch, dropSettlement, dropStep atomic.Bool
	dispatches, settlements                atomic.Int64
	drop                                   atomic.Bool
	admissions                             atomic.Int64
	dropCleanup                            atomic.Bool
	cleanups                               atomic.Int64
	cooldownAfter                          atomic.Int64
	cooldowns                              atomic.Int64
	appliedCooldown                        atomic.Int64
}

func proxied(t *testing.T, cfg Config, online bool) (*faultProxy, Config) {
	t.Helper()
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Hostname() == "" {
		t.Fatal("invalid Redis test endpoint")
	}
	if u.Scheme != "redis" {
		t.Skip("the RESP2 fault proxy requires a non-TLS Redis test server")
	}
	port := u.Port()
	if port == "" {
		port = "6379"
	}
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal("cannot create local fault proxy")
	}
	p := &faultProxy{
		listener: listener, upstream: net.JoinHostPort(u.Hostname(), port),
		clients: make(map[net.Conn]struct{}), online: online,
	}
	p.wg.Add(1)
	go p.accept()
	t.Cleanup(func() {
		_ = p.listener.Close()
		p.setOnline(false)
		p.wg.Wait()
	})
	u.Host = listener.Addr().String()
	cfg.URL = u.String()
	return p, cfg
}

func (p *faultProxy) setOnline(online bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.online = online
	if !online {
		for conn := range p.clients {
			_ = conn.Close()
		}
	}
}

func (p *faultProxy) accept() {
	defer p.wg.Done()
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if !p.online {
			p.mu.Unlock()
			_ = client.Close()
			continue
		}
		p.clients[client] = struct{}{}
		p.mu.Unlock()
		p.wg.Add(1)
		go p.serve(client)
	}
}

func (p *faultProxy) serve(client net.Conn) {
	defer p.wg.Done()
	defer func() {
		_ = client.Close()
		p.mu.Lock()
		delete(p.clients, client)
		p.mu.Unlock()
	}()
	server, err := net.DialTimeout("tcp", p.upstream, 2*time.Second)
	if err != nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(server, client)
		_ = server.Close()
	}()
	p.replies(bufio.NewReader(server), client)
	_ = server.Close()
	_ = client.Close()
	<-done
}

// Inspect complete RESP2 bulk replies, not requests. Dropping the reply
// *after* observing an admission tests an actual committed-but-unacked write.
func (p *faultProxy) replies(src *bufio.Reader, dst io.Writer) {
	for {
		line, err := src.ReadString('\n')
		if err != nil {
			return
		}
		var payload []byte
		if strings.HasPrefix(line, "$") {
			n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
			if err != nil || n < -1 || n > 16<<20 {
				return
			}
			if n >= 0 {
				payload = make([]byte, n+2)
				if _, err := io.ReadFull(src, payload); err != nil {
					return
				}
				if p.dropStep.Load() {
					var reply struct{ Data bool }
					if json.Unmarshal(payload[:n], &reply) == nil && reply.Data && p.dropStep.Swap(false) {
						return
					}
				}
				// TIME probes and cooldowns are both numbers. Arm this branch
				// only for a future deadline, never for an ordinary clock reply.
				if floor := p.cooldownAfter.Load(); floor > 0 {
					var response struct {
						Data int64 `json:"data"`
					}
					if json.Unmarshal(payload[:n], &response) == nil && response.Data >= floor {
						p.cooldowns.Add(1)
						p.appliedCooldown.Store(response.Data)
						return
					}
				}
				var reply struct {
					Data struct {
						Deduplicated *bool
						JobID        string `json:"job_id"`
						Outcome      string `json:"outcome"`
						ID           string `json:"id"`
						RunID        string `json:"run_id"`
						Status       string `json:"status"`
						ScheduleRuns *int   `json:"schedule_runs"`
					}
				}
				if json.Unmarshal(payload[:n], &reply) == nil {
					if reply.Data.Outcome == "enqueued" && reply.Data.JobID != "" && reply.Data.ID != "" {
						p.dispatches.Add(1)
						if p.dropDispatch.Swap(false) {
							return
						}
					}
					if reply.Data.Status == "completed" && reply.Data.RunID != "" && reply.Data.ID != "" {
						p.settlements.Add(1)
						if p.dropSettlement.Swap(false) {
							return
						}
					}
					if reply.Data.Deduplicated != nil {
						p.admissions.Add(1)
						if p.drop.Swap(false) {
							return
						}
					}
					if reply.Data.ScheduleRuns != nil {
						p.cleanups.Add(1)
						if p.dropCleanup.Swap(false) {
							return
						}
					}
				}
			}
		}
		if _, err := io.WriteString(dst, line); err != nil {
			return
		}
		if payload != nil {
			if _, err := dst.Write(payload); err != nil {
				return
			}
		}
	}
}
