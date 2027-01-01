package redis

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mudssky/jobloom/go/internal/claimstats"
)

// Count HGETs on this namespace's Jobs hash, including inner Run members.
// Promotion reads precede the global-limit check; reservation also removes
// a delayed index member, so ZREM itself is not evidence of a promotion.
// Count commands only on the dedicated ephemeral server, never retain,
// print or return raw monitor traffic. ECHO marks the end of one claim.
func observeClaim(t *testing.T, b *Backend) func() func() claimstats.Counts {
	return observeLookup(t, b, false)
}

func observeLookup(t *testing.T, b *Backend, due bool) func() func() claimstats.Counts {
	return func() func() claimstats.Counts {
		if os.Getenv("JOBLOOM_TEST_EPHEMERAL") != "1" {
			t.Fatal("C42 requires scripts/test-services.sh")
		}
		opts := b.client.Options()
		conn, err := opts.Dialer(t.Context(), opts.Network, opts.Addr)
		if err != nil {
			t.Fatal("cannot open isolated claim counter")
		}
		t.Cleanup(func() { _ = conn.Close() })
		if conn.SetDeadline(time.Now().Add(5*time.Second)) != nil {
			t.Fatal("counter deadline")
		}
		reader := bufio.NewReader(conn)
		send := func(parts ...string) {
			var req strings.Builder
			fmt.Fprintf(&req, "*%d\r\n", len(parts))
			for _, part := range parts {
				fmt.Fprintf(&req, "$%d\r\n%s\r\n", len(part), part)
			}
			if _, err := conn.Write([]byte(req.String())); err != nil {
				t.Fatal("counter setup failed")
			}
			if line, err := reader.ReadString('\n'); err != nil || line != "+OK\r\n" {
				t.Fatal("counter unavailable")
			}
		}
		if opts.Password != "" {
			if opts.Username == "" {
				send("AUTH", opts.Password)
			} else {
				send("AUTH", opts.Username, opts.Password)
			}
		}
		send("MONITOR")
		return func() claimstats.Counts {
			defer conn.Close()
			marker := newID("end")
			if err := b.client.Echo(t.Context(), marker).Err(); err != nil {
				t.Fatal("counter marker failed")
			}
			var counts claimstats.Counts
			promoting := false
			for {
				line, err := reader.ReadString('\n')
				if err != nil {
					t.Fatal("incomplete claim counter")
				}
				if strings.Contains(line, marker) {
					return counts
				}
				if !strings.Contains(line, " lua]") || !strings.Contains(line, b.prefix+":v1/") {
					continue
				}
				if due {
					if strings.Contains(line, `"HGET" "`+b.prefix+`:v1/schedules"`) {
						counts.Candidates++
					}
					if strings.Contains(line, `"ZRANGEBYLEX" "`+b.prefix+`:v1/schedules:due"`) && strings.Contains(line, `"LIMIT" "0" "64"`) {
						counts.Lookups++
					}
					continue
				}
				if strings.Contains(line, `"ZRANGEBYSCORE" "`+b.prefix+`:v1/q:`) && strings.Contains(line, `:delayed"`) {
					promoting = true
				}
				if strings.Contains(line, `"HGET" "`+b.prefix+`:v1/configs"`) {
					promoting = false
				}
				if strings.Contains(line, `"HGET" "`+b.prefix+`:v1/jobs"`) {
					if promoting {
						counts.Promoted++
					} else {
						counts.Candidates++
					}
				}
				if strings.Contains(line, `"ZRANGE"`) || strings.Contains(line, `"ZRANGEBYSCORE"`) {
					counts.Lookups++
				}
			}
		}
	}
}
