package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"testing"
)

func TestMachineFailureIsOneRecord(t *testing.T) {
	if os.Getenv("JOBLOOM_CLI_FAILURE_HELPER") == "1" {
		os.Args = []string{"jobloom", "health", "--json"}
		main()
		return
	}
	// A loopback listener that always drops the handshake, not an external
	// service. Exercise the real process stderr as well as cli.Run's writer.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	addr := ln.Addr().String()
	// Also exercise refusal at dial time, when the connection pool logs.
	for _, refused := range []bool{false, true} {
		if refused {
			_ = ln.Close()
		}
		secret := rand.Text()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMachineFailureIsOneRecord$")
		cmd.Env = append(os.Environ(), "JOBLOOM_CLI_FAILURE_HELPER=1", "JOBLOOM_DSN=redis://:"+secret+"@"+addr)
		raw, err := cmd.CombinedOutput()
		var result map[string]string
		if err == nil || json.Unmarshal(raw, &result) != nil || result["code"] != "backend_unavailable" ||
			bytes.Contains(raw, []byte(secret)) || bytes.Contains(raw, []byte(addr)) {
			t.Fatal("expected one safe JSON error, without connection diagnostics")
		}
	}
}
