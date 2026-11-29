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

//go:build linux

package runner

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/ptyframe"
)

type syncOut struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncOut) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncOut) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func ptyTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestRunPTY_AllocatesTTYAndSetsEnvAndSize(t *testing.T) {
	var stdout syncOut
	code, err := RunPTY(ptyTestContext(t), PTYOptions{
		Command: []string{"sh", "-c", `tty && echo "TERM=$TERM" && stty size`},
		Rows:    37,
		Cols:    111,
		Term:    "xterm-256color",
		Stdout:  &stdout,
	})
	if err != nil {
		t.Fatalf("RunPTY: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (output: %q)", code, stdout.String())
	}
	got := stdout.String()
	if !strings.Contains(got, "/dev/pts/") {
		t.Errorf("expected tty output to contain /dev/pts/, got %q", got)
	}
	if !strings.Contains(got, "TERM=xterm-256color") {
		t.Errorf("expected TERM=xterm-256color, got %q", got)
	}
	if !strings.Contains(got, "37 111") {
		t.Errorf("expected initial stty size 37 111, got %q", got)
	}
}

func TestRunPTY_FramedResizeAndSIGWINCH(t *testing.T) {
	stdinR, stdinW := io.Pipe()
	t.Cleanup(func() {
		_ = stdinR.Close()
		_ = stdinW.Close()
	})
	fw := ptyframe.NewWriter(stdinW)

	stdout := &syncOut{}
	var (
		code int
		err  error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		code, err = RunPTY(ptyTestContext(t), PTYOptions{
			Command: []string{"sh", "-c", `
				trap 'echo "RESIZED:$(stty size)"; exit 0' WINCH
				echo "INIT:$(stty size)"
				sleep 5 & wait
			`},
			Rows:   24,
			Cols:   80,
			Framed: true,
			Stdin:  stdinR,
			Stdout: stdout,
		})
	}()

	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(stdout.String(), "INIT:24 80") {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for INIT:24 80, got %q", stdout.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	if werr := fw.WriteResize(50, 140); werr != nil {
		t.Fatalf("WriteResize: %v", werr)
	}
	_ = fw.Close()

	<-done
	if err != nil {
		t.Fatalf("RunPTY: %v", err)
	}
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 (output: %q)", code, stdout.String())
	}
	if !strings.Contains(stdout.String(), "RESIZED:50 140") {
		t.Errorf("expected RESIZED:50 140, got %q", stdout.String())
	}
}

func TestRunPTY_PropagatesExitCodeAndSignal(t *testing.T) {
	t.Run("non-zero exit code", func(t *testing.T) {
		code, err := RunPTY(ptyTestContext(t), PTYOptions{
			Command: []string{"sh", "-c", "exit 17"},
		})
		if err != nil {
			t.Fatalf("RunPTY: %v", err)
		}
		if code != 17 {
			t.Errorf("exit code = %d, want 17", code)
		}
	})

	t.Run("signal forwarding", func(t *testing.T) {
		stdout := &syncOut{}
		sigs := make(chan os.Signal, 1)
		var (
			code int
			err  error
		)
		done := make(chan struct{})
		go func() {
			defer close(done)
			code, err = RunPTY(ptyTestContext(t), PTYOptions{
				Command: []string{"sh", "-c", "echo ready; sleep 30"},
				Stdout:  stdout,
				Signals: sigs,
			})
		}()

		deadline := time.Now().Add(5 * time.Second)
		for !strings.Contains(stdout.String(), "ready") {
			if time.Now().After(deadline) {
				t.Fatalf("process never printed ready, got %q", stdout.String())
			}
			time.Sleep(10 * time.Millisecond)
		}
		sigs <- os.Interrupt
		<-done
		if err != nil {
			t.Fatalf("RunPTY: %v", err)
		}
		if code != 130 {
			t.Errorf("exit code = %d, want 130 (SIGINT)", code)
		}
	})
}

func TestRunPTY_CtrlCByteReachesChild(t *testing.T) {
	stdinR, stdinW := io.Pipe()
	t.Cleanup(func() {
		_ = stdinR.Close()
		_ = stdinW.Close()
	})
	fw := ptyframe.NewWriter(stdinW)

	stdout := &syncOut{}
	var (
		code int
		err  error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		code, err = RunPTY(ptyTestContext(t), PTYOptions{
			Command: []string{"sh", "-c", `trap 'echo CAUGHT; exit 42' INT; echo READY; sleep 30`},
			Framed:  true,
			Stdin:   stdinR,
			Stdout:  stdout,
		})
	}()

	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(stdout.String(), "READY") {
		if time.Now().After(deadline) {
			t.Fatalf("process never printed READY, got %q", stdout.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	if werr := fw.WriteData([]byte{0x03}); werr != nil {
		t.Fatalf("WriteData(Ctrl-C): %v", werr)
	}
	_ = fw.Close()

	<-done
	if err != nil {
		t.Fatalf("RunPTY: %v", err)
	}
	if code != 42 {
		t.Errorf("exit code = %d, want 42 (output: %q)", code, stdout.String())
	}
}
