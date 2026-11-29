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

package main

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/google/ax/internal/guest"
	"github.com/google/ax/internal/ptyframe"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"golang.org/x/term"
)

const (
	sshSessionTimeout        = 24 * time.Hour
	defaultSSHTerm           = "xterm-256color"
	defaultPTYRows    uint16 = 24
	defaultPTYCols    uint16 = 80
)

type execFunc func(context.Context, guest.ExecOptions) (int, error)

func wrapPTYCommand(cmd []string, rows, cols uint16) []string {
	if rows == 0 {
		rows = defaultPTYRows
	}
	if cols == 0 {
		cols = defaultPTYCols
	}
	script := fmt.Sprintf(
		`for r in %s/ax-runner "$(command -v ax-runner 2>/dev/null)"; do `+
			`[ -n "$r" ] && [ -x "$r" ] && exec "$r" pty --rows %d --cols %d --framed -- "$@"; `+
			`done; echo 'ax ssh: ax-runner not found in container (pass -T to run without a PTY)' >&2; exit 127`,
		v1alpha1.RunnerMountPath, rows, cols,
	)
	wrapped := make([]string, 0, 4+len(cmd))
	wrapped = append(wrapped, "sh", "-c", script, "_")
	wrapped = append(wrapped, cmd...)
	return wrapped
}

func runSSHPTY(execFn execFunc, stdin *os.File, stdout, stderr io.Writer, cmdToRun []string) (int, error) {
	fd := int(stdin.Fd())
	oldState, err := term.MakeRaw(fd)
	if err != nil {
		return 1, fmt.Errorf("enabling raw terminal mode: %w", err)
	}
	var restoreOnce sync.Once
	restore := func() {
		restoreOnce.Do(func() {
			_ = term.Restore(fd, oldState)
		})
	}
	defer restore()

	rows, cols := terminalSize(fd)
	termType := os.Getenv("TERM")
	if termType == "" {
		termType = defaultSSHTerm
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, sshTerminationSignals()...)
	defer signal.Stop(sigs)

	stdinR, stdinW := io.Pipe()
	defer stdinW.Close()
	defer stdinR.Close()

	fw := ptyframe.NewWriter(stdinW)
	go pumpPTYInput(stdin, fw, func() { _ = stdinW.Close() })
	go pumpPTYResize(ctx, fd, notifyTerminalResize(ctx), fw)

	exitCode, execErr := execFn(ctx, guest.ExecOptions{
		Command: wrapPTYCommand(cmdToRun, rows, cols),
		Env:     map[string]string{"TERM": termType},
		Stdin:   stdinR,
		Stdout:  stdout,
		Stderr:  stderr,
		Signals: sigs,
		Timeout: sshSessionTimeout,
	})
	// Restore the terminal before returning so any error or shell prompt prints cleanly.
	restore()
	return exitCode, execErr
}

func pumpPTYInput(r io.Reader, fw *ptyframe.Writer, onDone func()) {
	defer onDone()
	buf := make([]byte, 32*1024)
	for {
		n, readErr := r.Read(buf)
		if n > 0 {
			if err := fw.WriteData(buf[:n]); err != nil {
				return
			}
		}
		if readErr != nil {
			_ = fw.Close()
			return
		}
	}
}

func pumpPTYResize(ctx context.Context, fd int, resizeCh <-chan struct{}, fw *ptyframe.Writer) {
	if resizeCh == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-resizeCh:
			if !ok {
				return
			}
			rows, cols := terminalSize(fd)
			if err := fw.WriteResize(rows, cols); err != nil {
				return
			}
		}
	}
}

func terminalSize(fd int) (rows, cols uint16) {
	w, h, err := term.GetSize(fd)
	if err != nil || w <= 0 || h <= 0 {
		return defaultPTYRows, defaultPTYCols
	}
	return clampToUint16(h), clampToUint16(w)
}

func clampToUint16(v int) uint16 {
	if v <= 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}
