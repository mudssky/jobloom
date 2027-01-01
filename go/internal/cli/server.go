package cli

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/cli/relay"
	"github.com/mudssky/jobloom/go/webui"
)

// Only a literal loopback listener is supported. Checking Host as well as
// the bind address prevents a DNS-rebound site from reading local Ops data.
func localOnly(addr string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin, site := r.Header.Get("Origin"), r.Header.Get("Sec-Fetch-Site")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
		if r.Host != addr || len(r.Header.Values("Origin")) > 1 || origin != "" && origin != "http://"+addr ||
			site != "" && site != "none" && site != "same-origin" {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(jl.ErrForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a application) ui(ctx context.Context, c command) error {
	addr := c.flags["addr"]
	if addr == "" {
		addr = "127.0.0.1:8787"
	}
	address, err := netip.ParseAddrPort(addr)
	if err != nil || !address.Addr().IsLoopback() || address.Addr().Zone() != "" {
		return jl.ErrInvalidArgument
	}
	allow := c.flags["allow-writes"] != ""
	var handler http.Handler
	mode := "direct"
	if targets := c.flags["endpoints"]; targets != "" {
		mode = "federated"
		handler, err = relay.NewFederation(targets, allow, a.getenv)
	} else {
		if allow {
			return jl.ErrForbidden
		}
		src, sourceErr := a.source(c)
		if sourceErr != nil {
			return sourceErr
		}
		connect, stop := context.WithTimeout(ctx, 15*time.Second)
		b, e := src.open(connect, false)
		stop()
		if e != nil {
			return e
		}
		defer b.Close()
		handler, err = relay.NewDirect(direct(b), a.getenv)
	}
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", address.String())
	if err != nil {
		return jl.ErrBackendUnavailable
	}
	defer listener.Close()
	live := listener.Addr().String()
	web := &http.Server{Handler: localOnly(live, webui.Gateway(handler)), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second,
		WriteTimeout: 130 * time.Second, IdleTimeout: 45 * time.Second, MaxHeaderBytes: 32 << 10, ErrorLog: log.New(io.Discard, "", 0)}
	meta := map[string]string{"mode": mode, "address": live, "inventory": "/services"}
	if !a.machine {
		meta["console"] = "http://" + live + "/"
	}
	if err := a.result(meta); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- web.Serve(listener) }()
	select {
	case <-ctx.Done():
		grace, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err = web.Shutdown(grace); err != nil {
			_ = web.Close()
		}
		<-done
	case err = <-done:
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return jl.ErrBackendUnavailable
	}
	return nil
}
