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
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/ax/internal/ptyframe"
	"golang.org/x/sys/unix"
)

const ptyOutputDrainTimeout = 150 * time.Millisecond

// RunPTY allocates a pseudo-terminal, runs opts.Command attached to it as its
// controlling terminal, relays I/O and resize events, and returns the exit code.
func RunPTY(ctx context.Context, opts PTYOptions) (int, error) {
	if len(opts.Command) == 0 {
		return 1, errors.New("pty: command cannot be empty")
	}

	rows := opts.Rows
	if rows == 0 {
		rows = defaultPTYRows
	}
	cols := opts.Cols
	if cols == 0 {
		cols = defaultPTYCols
	}

	ptmx, pts, err := openPTY()
	if err != nil {
		return 1, fmt.Errorf("opening pty: %w", err)
	}
	closeMaster := sync.OnceFunc(func() { _ = ptmx.Close() })
	defer closeMaster()

	if err := setPTYSize(ptmx, rows, cols); err != nil {
		_ = pts.Close()
		return 1, fmt.Errorf("setting initial pty size: %w", err)
	}

	cmd := exec.Command(opts.Command[0], opts.Command[1:]...)
	cmd.Stdin = pts
	cmd.Stdout = pts
	cmd.Stderr = pts
	if opts.Term != "" {
		cmd.Env = withEnvVar(os.Environ(), "TERM", opts.Term)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setsid:  true,
		Setctty: true,
		Ctty:    0,
	}

	if err := cmd.Start(); err != nil {
		_ = pts.Close()
		return 1, fmt.Errorf("starting command: %w", err)
	}
	// Close the slave side in the parent so reading the master observes EIO
	// once the child (and any descendants holding it) exits.
	_ = pts.Close()

	outputDone := make(chan struct{})
	go func() {
		defer close(outputDone)
		if opts.Stdout == nil {
			return
		}
		buf := make([]byte, 32*1024)
		for {
			n, readErr := ptmx.Read(buf)
			if n > 0 {
				if _, writeErr := opts.Stdout.Write(buf[:n]); writeErr != nil {
					return
				}
			}
			if readErr != nil {
				return
			}
		}
	}()

	if opts.Stdin != nil {
		go relayPTYInput(opts.Stdin, ptmx, opts.Framed)
	}

	done := make(chan struct{})
	if opts.Signals != nil {
		go forwardPTYSignals(done, ptmx, cmd.Process.Pid, opts.Signals)
	}
	go func() {
		select {
		case <-ctx.Done():
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		case <-done:
		}
	}()

	waitErr := cmd.Wait()
	close(done)

	// Allow kernel PTY buffer to drain before closing the master fd, while
	// bounding the wait in case a background descendant kept the slave fd open.
	select {
	case <-outputDone:
	case <-time.After(ptyOutputDrainTimeout):
		closeMaster()
		<-outputDone
	}
	closeMaster()

	if waitErr == nil {
		return 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return 128 + int(ws.Signal()), nil
		}
		return exitErr.ExitCode(), nil
	}
	return 1, waitErr
}

func openPTY() (*os.File, *os.File, error) {
	fd, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	ptmx := os.NewFile(uintptr(fd), "/dev/ptmx")

	if err := unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0); err != nil {
		_ = ptmx.Close()
		return nil, nil, fmt.Errorf("unlocking pty slave: %w", err)
	}
	ptn, err := unix.IoctlGetInt(fd, unix.TIOCGPTN)
	if err != nil {
		_ = ptmx.Close()
		return nil, nil, fmt.Errorf("querying pty number: %w", err)
	}

	slavePath := fmt.Sprintf("/dev/pts/%d", ptn)
	pts, err := os.OpenFile(slavePath, os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		_ = ptmx.Close()
		return nil, nil, fmt.Errorf("opening %s: %w", slavePath, err)
	}
	return ptmx, pts, nil
}

func setPTYSize(ptmx *os.File, rows, cols uint16) error {
	if rows == 0 || cols == 0 {
		return nil
	}
	return unix.IoctlSetWinsize(int(ptmx.Fd()), unix.TIOCSWINSZ, &unix.Winsize{
		Row: rows,
		Col: cols,
	})
}

func relayPTYInput(r io.Reader, ptmx *os.File, framed bool) {
	if !framed {
		_, _ = io.Copy(ptmx, r)
		return
	}
	_ = ptyframe.DecodeLoop(r,
		func(data []byte) error {
			_, err := ptmx.Write(data)
			return err
		},
		func(rows, cols uint16) error {
			return setPTYSize(ptmx, rows, cols)
		},
	)
}

func forwardPTYSignals(done <-chan struct{}, ptmx *os.File, childPID int, sigs <-chan os.Signal) {
	for {
		select {
		case <-done:
			return
		case s, ok := <-sigs:
			if !ok {
				return
			}
			sig, ok := s.(syscall.Signal)
			if !ok {
				continue
			}
			// Prefer the PTY foreground process group so interactive signals reach
			// the active job, falling back to the direct child's session group.
			if pgid, err := unix.IoctlGetInt(int(ptmx.Fd()), unix.TIOCGPGRP); err == nil && pgid > 0 {
				_ = syscall.Kill(-pgid, sig)
			} else {
				_ = syscall.Kill(-childPID, sig)
			}
		}
	}
}

func withEnvVar(env []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	for _, entry := range env {
		if !strings.HasPrefix(entry, prefix) {
			out = append(out, entry)
		}
	}
	return append(out, prefix+value)
}
