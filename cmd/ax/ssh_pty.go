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

	"github.com/google/ax/internal/guest"
	"golang.org/x/term"
)

const (
	defaultSSHTerm        = "xterm-256color"
	defaultPTYRows uint16 = 24
	defaultPTYCols uint16 = 80
)

type execWSFunc func(context.Context, guest.ExecWSOptions) (int, error)

func runSSHPTY(execFn execWSFunc, stdin *os.File, stdout, stderr io.Writer, cmdToRun []string) (int, error) {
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

	// Forward termination signals sent to the ax process itself by canceling ctx,
	// which closes the WebSocket and triggers SIGHUP in the remote PTY.
	// Keyboard Ctrl-C arrives as byte 0x03 in raw mode and flows over stdin.
	termSigs := make(chan os.Signal, 2)
	signal.Notify(termSigs, sshTerminationSignals()...)
	defer signal.Stop(termSigs)
	go func() {
		select {
		case <-ctx.Done():
		case <-termSigs:
			cancel()
		}
	}()

	resizeCh := make(chan guest.TerminalSize, 4)
	go pumpPTYResize(ctx, fd, notifyTerminalResize(ctx), resizeCh)

	exitCode, execErr := execFn(ctx, guest.ExecWSOptions{
		Command:     cmdToRun,
		Env:         map[string]string{"TERM": termType},
		TTY:         true,
		InitialSize: guest.TerminalSize{Rows: rows, Cols: cols},
		Stdin:       stdin,
		Stdout:      stdout,
		Stderr:      stderr,
		Resize:      resizeCh,
	})
	restore()
	return exitCode, execErr
}

func pumpPTYResize(ctx context.Context, fd int, sigCh <-chan struct{}, out chan<- guest.TerminalSize) {
	if sigCh == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-sigCh:
			if !ok {
				return
			}
			rows, cols := terminalSize(fd)
			select {
			case out <- guest.TerminalSize{Rows: rows, Cols: cols}:
			case <-ctx.Done():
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
