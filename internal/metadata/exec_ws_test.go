// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package metadata

import (
	"bytes"
	"context"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/execws"
	"github.com/google/ax/internal/guest"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

type syncBytesBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBytesBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBytesBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func testDebugTask(debug bool) *v1alpha1.Task {
	return &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     "task123",
			Atespace: "default",
		},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{Image: "ghcr.io/test/img"},
			Debug:   debug,
		},
		Status: &v1alpha1.TaskStatus{
			State: v1alpha1.TaskState_TASK_STATE_RUNNING,
			Actor: "task123",
		},
	}
}

func execWSTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestMetadataServer_ExecWSRequiresDebug(t *testing.T) {
	srv := NewServer(0, testDebugTask(false), nil, ServerOptions{WorkspacePath: t.TempDir()})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop(context.Background())

	client, err := guest.Dial(srv.probeAddr, "default/task123")
	if err != nil {
		t.Fatalf("guest.Dial: %v", err)
	}
	defer client.Close()

	_, err = client.ExecWS(execWSTestContext(t), guest.ExecWSOptions{
		Command: []string{"echo", "nope"},
		TTY:     true,
	})
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 Forbidden when spec.debug is false, got: %v", err)
	}

	// Ensure /exec is not exposed on the loopback metadata listener.
	resp, err := http.Get(srv.MetadataURL() + execws.ExecPath + "?command=echo")
	if err != nil {
		t.Fatalf("GET metadata /exec: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("metadata /exec status = %d, want 404", resp.StatusCode)
	}
}

func TestMetadataServer_ExecWSPipesAndHalfClose(t *testing.T) {
	srv := NewServer(0, testDebugTask(true), nil, ServerOptions{WorkspacePath: t.TempDir()})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop(context.Background())

	client, err := guest.Dial(srv.probeAddr, "default/task123")
	if err != nil {
		t.Fatalf("guest.Dial: %v", err)
	}
	defer client.Close()

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer stdinR.Close()
	defer stdinW.Close()

	stdout := &syncBytesBuffer{}
	stderr := &syncBytesBuffer{}
	done := make(chan struct{})
	var (
		code    int
		execErr error
	)
	go func() {
		defer close(done)
		code, execErr = client.ExecWS(execWSTestContext(t), guest.ExecWSOptions{
			Command: []string{"sh", "-c", "cat; echo ERR >&2; exit 7"},
			TTY:     false,
			Stdin:   stdinR,
			Stdout:  stdout,
			Stderr:  stderr,
		})
	}()

	_, _ = io.WriteString(stdinW, "hello half-close\n")
	// Closing stdinW sends v5 ChannelClose(0) without tearing down the socket,
	// letting cat observe EOF while stdout/stderr drain.
	_ = stdinW.Close()

	<-done
	if execErr != nil {
		t.Fatalf("ExecWS: %v", execErr)
	}
	if code != 7 {
		t.Errorf("exit code = %d, want 7", code)
	}
	if got := stdout.String(); got != "hello half-close\n" {
		t.Errorf("stdout = %q, want %q", got, "hello half-close\n")
	}
	if got := stderr.String(); got != "ERR\n" {
		t.Errorf("stderr = %q, want %q", got, "ERR\n")
	}
}

func TestMetadataServer_ExecWSTTYResizeAndCtrlC(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("PTY allocation is only supported on Linux")
	}

	wsDir := t.TempDir()
	srv := NewServer(0, testDebugTask(true), nil, ServerOptions{WorkspacePath: wsDir})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop(context.Background())

	client, err := guest.Dial(srv.probeAddr, "default/task123")
	if err != nil {
		t.Fatalf("guest.Dial: %v", err)
	}
	defer client.Close()

	t.Run("tty size term and resize", func(t *testing.T) {
		stdinR, stdinW, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		defer stdinR.Close()
		defer stdinW.Close()

		resizeCh := make(chan guest.TerminalSize, 2)
		stdout := &syncBytesBuffer{}
		done := make(chan struct{})
		var (
			code    int
			execErr error
		)
		go func() {
			defer close(done)
			code, execErr = client.ExecWS(execWSTestContext(t), guest.ExecWSOptions{
				Command: []string{"sh", "-c", `
					trap 'echo "SIZE2:$(stty size)"; exit 17' WINCH
					echo "TTY:$(tty)"
					echo "TERM:$TERM"
					echo "PWD:$(pwd)"
					echo "SIZE1:$(stty size)"
					sleep 5 & wait
				`},
				Env:         map[string]string{"TERM": "xterm-256color"},
				TTY:         true,
				InitialSize: guest.TerminalSize{Rows: 38, Cols: 112},
				Stdin:       stdinR,
				Stdout:      stdout,
				Resize:      resizeCh,
			})
		}()

		deadline := time.Now().Add(5 * time.Second)
		for !strings.Contains(stdout.String(), "SIZE1:38 112") {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for SIZE1:38 112, got %q", stdout.String())
			}
			time.Sleep(10 * time.Millisecond)
		}

		resizeCh <- guest.TerminalSize{Rows: 52, Cols: 140}
		<-done
		if execErr != nil {
			t.Fatalf("ExecWS: %v", execErr)
		}
		if code != 17 {
			t.Errorf("exit code = %d, want 17 (output: %q)", code, stdout.String())
		}
		got := stdout.String()
		for _, want := range []string{"TTY:/dev/pts/", "TERM:xterm-256color", "PWD:" + wsDir, "SIZE1:38 112", "SIZE2:52 140"} {
			if !strings.Contains(got, want) {
				t.Errorf("output missing %q:\n%s", want, got)
			}
		}
	})

	t.Run("ctrl-c byte interrupts child", func(t *testing.T) {
		stdinR, stdinW, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		defer stdinR.Close()
		defer stdinW.Close()

		stdout := &syncBytesBuffer{}
		done := make(chan struct{})
		var (
			code    int
			execErr error
		)
		go func() {
			defer close(done)
			code, execErr = client.ExecWS(execWSTestContext(t), guest.ExecWSOptions{
				Command: []string{"sh", "-c", `trap 'echo CAUGHT; exit 42' INT; echo READY; sleep 30`},
				TTY:     true,
				Stdin:   stdinR,
				Stdout:  stdout,
			})
		}()

		deadline := time.Now().Add(5 * time.Second)
		for !strings.Contains(stdout.String(), "READY") {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for READY, got %q", stdout.String())
			}
			time.Sleep(10 * time.Millisecond)
		}

		_, _ = stdinW.Write([]byte{0x03})
		<-done
		if execErr != nil {
			t.Fatalf("ExecWS: %v", execErr)
		}
		if code != 42 {
			t.Errorf("exit code = %d, want 42 (output: %q)", code, stdout.String())
		}
	})
}

func TestMetadataServer_ExecWSTLSForcesHTTP11AndTargetActorHeader(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("PTY allocation is only supported on Linux")
	}

	srv := NewServer(0, testDebugTask(true), nil, ServerOptions{WorkspacePath: t.TempDir()})
	var gotActorHeader string
	tlsSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotActorHeader = r.Header.Get("ate-target-actor")
		srv.server.Handler.ServeHTTP(w, r)
	}))
	// Enable HTTP/2 on the TLS server (just like atenet-router) to confirm the
	// WebSocket client forces HTTP/1.1 ALPN for 101 Switching Protocols.
	tlsSrv.EnableHTTP2 = true
	tlsSrv.StartTLS()
	defer tlsSrv.Close()

	pool := x509.NewCertPool()
	pool.AddCert(tlsSrv.Certificate())
	tlsCfg := tlsSrv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsCfg.RootCAs = pool

	addr := strings.TrimPrefix(tlsSrv.URL, "https://")
	client, err := guest.DialTLS(addr, "default/task123", tlsCfg)
	if err != nil {
		t.Fatalf("guest.DialTLS: %v", err)
	}
	defer client.Close()

	var stdout syncBytesBuffer
	code, err := client.ExecWS(execWSTestContext(t), guest.ExecWSOptions{
		Command: []string{"tty"},
		TTY:     true,
		Stdout:  &stdout,
	})
	if err != nil {
		t.Fatalf("ExecWS over TLS: %v", err)
	}
	if code != 0 {
		t.Errorf("exit code = %d, want 0", code)
	}
	if !strings.Contains(stdout.String(), "/dev/pts/") {
		t.Errorf("stdout = %q, want /dev/pts/...", stdout.String())
	}
	if gotActorHeader != "default/task123" {
		t.Errorf("ate-target-actor = %q, want %q", gotActorHeader, "default/task123")
	}
}
