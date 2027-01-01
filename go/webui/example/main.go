// Command example serves a local, temporary JobLoom mount. Press Enter to exit.
// Run from go/ with: go run ./webui/example
package main

import (
	"bufio"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/webui"
)

func sample(ctx context.Context) (*jl.Loom, error) {
	loom := jl.New(jl.WithServiceName("library"), jl.WithDispatchPolicy("library", dispatchPolicy))
	if err := sampleDispatch(ctx, loom); err != nil {
		return nil, err
	}
	err := loom.RegisterJob("media.inspect", func(_ context.Context, j *jl.Job) error {
		if j.ItemKey != "cover" {
			return jl.Permanent(errors.New("missing input"))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	_, err = loom.SubmitRun(ctx, jl.SubmitRunRequest{TaskType: "media.inspect", Queue: "media", Items: []jl.SubmitRunItem{
		{ItemKey: "cover", Payload: json.RawMessage("1")}, {ItemKey: "text", Payload: json.RawMessage("2")}, {ItemKey: "audio", Payload: json.RawMessage("3")},
	}})
	if err != nil {
		return nil, err
	}
	if _, err = loom.RunOnce(ctx, "media", 3); err != nil {
		return nil, err
	}
	// The guarded dead-letter preview excludes Run members.
	if _, err = loom.Enqueue(ctx, "media.inspect", nil, jl.WithQueue("single")); err != nil {
		return nil, err
	}
	if _, err = loom.RunOnce(ctx, "single", 1); err != nil {
		return nil, err
	}
	if _, err = loom.Enqueue(ctx, "catalog.refresh", 42); err != nil {
		return nil, err
	}
	_, err = loom.RegisterSchedule(ctx, jl.Every("library.scan", time.Hour), func(context.Context) (string, error) { return "", nil })
	return loom, err
}

// A real deployment should use its own principal and CSRF policy.
func mount(loom *jl.Loom, token string) http.Handler {
	labels := jl.WithPublicLabels("Read input")
	if token == "" {
		return webui.Handler(loom.HTTPHandler(labels))
	}
	ops := loom.HTTPHandler(labels, jl.WithOpsWrites(), jl.WithOpsAuthorizer(func(r *http.Request, p jl.Permission) error {
		if p == jl.OpsRead {
			return nil
		}
		if p != jl.OpsControl && p != jl.OpsReplay && p != jl.OpsDispatch {
			return jl.ErrForbidden
		}
		if len(r.Header.Values("Authorization")) == 1 && subtle.ConstantTimeCompare(
			[]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) == 1 {
			return nil
		}
		return jl.ErrUnauthorized
	}))
	return webui.Handler(ops, jl.OpsControl, jl.OpsReplay, jl.OpsDispatch)
}

func run() error {
	ctx := context.Background()
	loom, err := sample(ctx)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/_jobloom/", http.StripPrefix("/_jobloom", mount(loom, os.Getenv("JOBLOOM_WEBUI_TOKEN"))))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer ln.Close()
	addr := ln.Addr().String()
	server := &http.Server{ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origins := r.Header.Values("Origin")
			if r.Host != addr || len(origins) > 1 || len(origins) == 1 && origins[0] != "http://"+addr {
				http.Error(w, "Forbidden", http.StatusForbidden)
				return
			}
			mux.ServeHTTP(w, r)
		})}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	fmt.Printf("http://%s/_jobloom/\n", addr)
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	grace, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := server.Shutdown(grace); err != nil {
		return err
	}
	if err := <-done; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "Could not serve the local example.")
		os.Exit(1)
	}
}
