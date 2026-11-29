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

//go:build unix

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/ax/internal/guest"
	"github.com/google/ax/internal/ptyframe"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"golang.org/x/sys/unix"
)

func openTestPTY(t *testing.T) (ptmx, pts *os.File) {
	t.Helper()
	fd, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open /dev/ptmx: %v", err)
	}
	ptmx = os.NewFile(uintptr(fd), "/dev/ptmx")
	t.Cleanup(func() { _ = ptmx.Close() })

	if err := unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0); err != nil {
		t.Fatalf("TIOCSPTLCK: %v", err)
	}
	ptn, err := unix.IoctlGetInt(fd, unix.TIOCGPTN)
	if err != nil {
		t.Fatalf("TIOCGPTN: %v", err)
	}
	pts, err = os.OpenFile(fmt.Sprintf("/dev/pts/%d", ptn), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatalf("open slave pty: %v", err)
	}
	t.Cleanup(func() { _ = pts.Close() })
	return ptmx, pts
}

func TestWrapPTYCommand(t *testing.T) {
	got := wrapPTYCommand([]string{"vim", "my file.txt"}, 40, 120)
	if len(got) != 6 || got[0] != "sh" || got[1] != "-c" || got[3] != "_" {
		t.Fatalf("unexpected wrapper prefix: %q", got)
	}
	if !strings.Contains(got[2], v1alpha1.RunnerMountPath+"/ax-runner") {
		t.Errorf("expected wrapper script to check %s/ax-runner, got %q", v1alpha1.RunnerMountPath, got[2])
	}
	if !strings.Contains(got[2], "pty --rows 40 --cols 120 --framed -- \"$@\"") {
		t.Errorf("expected wrapper script to pass size and --framed, got %q", got[2])
	}
	if !reflect.DeepEqual(got[4:], []string{"vim", "my file.txt"}) {
		t.Errorf("wrapped command args = %q, want [vim my file.txt]", got[4:])
	}
}

func TestRunSSHPTY_RawModeResizeAndRestore(t *testing.T) {
	ptmx, pts := openTestPTY(t)

	if err := unix.IoctlSetWinsize(int(ptmx.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Row: 33, Col: 99}); err != nil {
		t.Fatalf("set initial winsize: %v", err)
	}
	beforeTermios, err := unix.IoctlGetTermios(int(pts.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatalf("get initial termios: %v", err)
	}
	if beforeTermios.Lflag&(unix.ECHO|unix.ICANON) == 0 {
		t.Fatalf("expected test PTY to start in cooked mode, Lflag=%#x", beforeTermios.Lflag)
	}

	t.Setenv("TERM", "screen-256color")

	var (
		gotOpts     guest.ExecOptions
		rawLflag    uint32
		decodedData bytes.Buffer
		gotResizes  [][2]uint16
		decodeDone  = make(chan error, 1)
	)

	execFn := func(ctx context.Context, opts guest.ExecOptions) (int, error) {
		gotOpts = opts

		// Confirm stdin was placed into raw mode while Exec is running.
		curTermios, err := unix.IoctlGetTermios(int(pts.Fd()), unix.TCGETS)
		if err != nil {
			return 1, err
		}
		rawLflag = curTermios.Lflag

		go func() {
			decodeDone <- ptyframe.DecodeLoop(opts.Stdin, func(p []byte) error {
				_, werr := decodedData.Write(p)
				return werr
			}, func(rows, cols uint16) error {
				gotResizes = append(gotResizes, [2]uint16{rows, cols})
				return nil
			})
		}()

		// Write keystrokes to PTY master; they should arrive as framed data.
		if _, err := ptmx.Write([]byte("ls\r")); err != nil {
			return 1, err
		}
		deadline := time.Now().Add(3 * time.Second)
		for decodedData.String() != "ls\r" {
			if time.Now().After(deadline) {
				return 1, fmt.Errorf("timed out waiting for framed keystrokes, got %q", decodedData.String())
			}
			time.Sleep(10 * time.Millisecond)
		}

		// Resize PTY master and deliver SIGWINCH; pumpPTYResize should emit a resize frame.
		if err := unix.IoctlSetWinsize(int(ptmx.Fd()), unix.TIOCSWINSZ, &unix.Winsize{Row: 55, Col: 150}); err != nil {
			return 1, err
		}
		_ = syscall.Kill(os.Getpid(), syscall.SIGWINCH)
		deadline = time.Now().Add(3 * time.Second)
		for len(gotResizes) == 0 {
			if time.Now().After(deadline) {
				return 1, fmt.Errorf("timed out waiting for resize frame")
			}
			time.Sleep(10 * time.Millisecond)
		}
		return 17, nil
	}

	var stdout, stderr bytes.Buffer
	code, err := runSSHPTY(execFn, pts, &stdout, &stderr, []string{"vim"})
	if err != nil {
		t.Fatalf("runSSHPTY: %v", err)
	}
	if code != 17 {
		t.Errorf("exit code = %d, want 17", code)
	}
	if rawLflag&(unix.ECHO|unix.ICANON) != 0 {
		t.Errorf("expected raw mode during Exec (ECHO|ICANON cleared), got Lflag=%#x", rawLflag)
	}
	afterTermios, err := unix.IoctlGetTermios(int(pts.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatalf("get restored termios: %v", err)
	}
	if afterTermios.Lflag != beforeTermios.Lflag {
		t.Errorf("termios Lflag not restored: got %#x, want %#x", afterTermios.Lflag, beforeTermios.Lflag)
	}
	if gotOpts.Env["TERM"] != "screen-256color" {
		t.Errorf("TERM = %q, want screen-256color", gotOpts.Env["TERM"])
	}
	if gotOpts.Timeout != sshSessionTimeout {
		t.Errorf("Timeout = %v, want %v", gotOpts.Timeout, sshSessionTimeout)
	}
	if len(gotOpts.Command) < 5 || !strings.Contains(gotOpts.Command[2], "--rows 33 --cols 99") {
		t.Errorf("expected initial 33x99 in wrapped command, got %q", gotOpts.Command)
	}
	if !reflect.DeepEqual(gotResizes, [][2]uint16{{55, 150}}) {
		t.Errorf("resizes = %v, want [[55 150]]", gotResizes)
	}
	if derr := <-decodeDone; derr != nil && !errors.Is(derr, io.EOF) && !errors.Is(derr, io.ErrClosedPipe) {
		t.Errorf("frame decoder error: %v", derr)
	}
}

func TestRunSSHPTY_RestoresTerminalOnExecError(t *testing.T) {
	_, pts := openTestPTY(t)
	beforeTermios, err := unix.IoctlGetTermios(int(pts.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatalf("get initial termios: %v", err)
	}

	wantErr := errors.New("boom")
	var stdout, stderr bytes.Buffer
	code, gotErr := runSSHPTY(func(context.Context, guest.ExecOptions) (int, error) {
		return 1, wantErr
	}, pts, &stdout, &stderr, []string{"/bin/sh"})
	if !errors.Is(gotErr, wantErr) {
		t.Fatalf("err = %v, want %v", gotErr, wantErr)
	}
	if code != 1 {
		t.Errorf("code = %d, want 1", code)
	}
	afterTermios, err := unix.IoctlGetTermios(int(pts.Fd()), unix.TCGETS)
	if err != nil {
		t.Fatalf("get restored termios: %v", err)
	}
	if afterTermios.Lflag != beforeTermios.Lflag {
		t.Errorf("termios Lflag not restored after error: got %#x, want %#x", afterTermios.Lflag, beforeTermios.Lflag)
	}
}

func TestRunSSHPTY_DefaultsEmptyTerm(t *testing.T) {
	_, pts := openTestPTY(t)
	t.Setenv("TERM", "")

	var gotTerm string
	code, err := runSSHPTY(func(_ context.Context, opts guest.ExecOptions) (int, error) {
		gotTerm = opts.Env["TERM"]
		return 0, nil
	}, pts, io.Discard, io.Discard, []string{"/bin/sh"})
	if err != nil || code != 0 {
		t.Fatalf("runSSHPTY = (%d, %v), want (0, nil)", code, err)
	}
	if gotTerm != defaultSSHTerm {
		t.Errorf("TERM = %q, want %q", gotTerm, defaultSSHTerm)
	}
}

func TestIsTerminalRejectsPipeAndDevNull(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer r.Close()
	defer w.Close()

	devNull, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatalf("open %s: %v", os.DevNull, err)
	}
	defer devNull.Close()

	origStdin := os.Stdin
	t.Cleanup(func() { os.Stdin = origStdin })

	os.Stdin = r
	if stdinIsTerminal() {
		t.Errorf("stdinIsTerminal() = true for pipe, want false")
	}

	os.Stdin = devNull
	if stdinIsTerminal() {
		t.Errorf("stdinIsTerminal() = true for %s, want false", os.DevNull)
	}

	_, pts := openTestPTY(t)
	os.Stdin = pts
	if !stdinIsTerminal() {
		t.Errorf("stdinIsTerminal() = false for PTY slave, want true")
	}
}
