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
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/internal/execws"
	"github.com/gorilla/websocket"
)

const (
	defaultExecRows     uint16 = 24
	defaultExecCols     uint16 = 80
	execDrainTimeout           = 150 * time.Millisecond
	execPingInterval           = 30 * time.Second
	execAssignWaitLimit        = 10 * time.Second
)

var execUpgrader = websocket.Upgrader{
	Subprotocols: []string{execws.Subprotocol},
	// Allow CLI and browser (e.g. xterm.js) clients reaching the guest port.
	CheckOrigin: func(*http.Request) bool { return true },
}

type execParams struct {
	command []string
	cwd     string
	env     map[string]string
	tty     bool
	stdin   bool
	stdout  bool
	stderr  bool
	rows    uint16
	cols    uint16
}

func (s *Server) handleExecWS(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	debugEnabled, workspaceDir := s.waitForExecConfig(r.Context())
	if !debugEnabled {
		http.Error(w, "guest services disabled; set spec.debug: true on the Task to enable ax ssh", http.StatusForbidden)
		return
	}

	params, err := parseExecParams(r, workspaceDir)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if params.tty && !ptySupported() {
		http.Error(w, "pty allocation is only supported on Linux", http.StatusNotImplemented)
		return
	}

	conn, err := execUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	if conn.Subprotocol() != execws.Subprotocol {
		_ = conn.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseProtocolError, "expected subprotocol "+execws.Subprotocol),
			time.Now().Add(time.Second),
		)
		_ = conn.Close()
		return
	}

	writer := execws.NewWriter(conn)
	stopPing := make(chan struct{})
	defer close(stopPing)
	go keepaliveWS(stopPing, writer)

	if params.tty {
		runExecTTY(conn, writer, params)
		return
	}
	runExecPipes(conn, writer, params)
}

func (s *Server) waitForExecConfig(ctx context.Context) (debug bool, workspaceDir string) {
	s.mu.RLock()
	hasTask := s.task != nil
	acceptPushes := s.acceptPushes
	s.mu.RUnlock()

	if !hasTask && acceptPushes {
		timer := time.NewTimer(execAssignWaitLimit)
		select {
		case <-s.assignmentCh:
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.task.GetSpec().GetDebug(), s.guestCfg.Workspace
}

func parseExecParams(r *http.Request, defaultWorkspace string) (execParams, error) {
	q := r.URL.Query()
	cmd := q["command"]
	if len(cmd) == 0 {
		return execParams{}, errors.New("missing command query parameter")
	}

	tty := q.Get("tty") == "true"
	stdin := q.Get("stdin") == "true"
	stdout := q.Get("stdout") == "true"
	stderr := q.Get("stderr") == "true"
	if !stdin && !stdout && !stderr {
		stdout = true
		stderr = !tty
	}

	cwd := q.Get("cwd")
	if cwd == "" {
		cwd = defaultWorkspace
	}

	env := make(map[string]string)
	for _, entry := range q["env"] {
		if k, v, ok := strings.Cut(entry, "="); ok && k != "" {
			env[k] = v
		}
	}

	return execParams{
		command: cmd,
		cwd:     cwd,
		env:     env,
		tty:     tty,
		stdin:   stdin,
		stdout:  stdout,
		stderr:  stderr,
		rows:    parseUint16Or(q.Get("rows"), defaultExecRows),
		cols:    parseUint16Or(q.Get("cols"), defaultExecCols),
	}, nil
}

func parseUint16Or(raw string, fallback uint16) uint16 {
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseUint(raw, 10, 16)
	if err != nil || v == 0 {
		return fallback
	}
	return uint16(v)
}

func keepaliveWS(stop <-chan struct{}, w *execws.Writer) {
	ticker := time.NewTicker(execPingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if err := w.WritePing(); err != nil {
				return
			}
		}
	}
}

func runExecTTY(conn *websocket.Conn, writer *execws.Writer, params execParams) {
	defer writer.CloseNormal()

	ptmx, pts, err := openPTY()
	if err != nil {
		_ = writer.WriteChannel(execws.ChannelError, execws.MarshalErrorStatus(err))
		return
	}
	closeMaster := sync.OnceFunc(func() { _ = ptmx.Close() })
	defer closeMaster()

	if err := setPTYSize(ptmx, params.rows, params.cols); err != nil {
		_ = pts.Close()
		_ = writer.WriteChannel(execws.ChannelError, execws.MarshalErrorStatus(err))
		return
	}

	cmd := buildExecCommand(params)
	cmd.Stdin = pts
	cmd.Stdout = pts
	cmd.Stderr = pts
	attachPTYAttrs(cmd)

	if err := cmd.Start(); err != nil {
		_ = pts.Close()
		_ = writer.WriteChannel(execws.ChannelError, execws.MarshalErrorStatus(err))
		return
	}
	_ = pts.Close()

	outputDone := make(chan struct{})
	go func() {
		defer close(outputDone)
		streamReaderToChannel(ptmx, writer, execws.ChannelStdout)
	}()

	childDone := make(chan struct{})
	go func() {
		readWSInputs(conn, params.stdin,
			func(data []byte) error {
				_, werr := ptmx.Write(data)
				return werr
			},
			func(sz execws.TerminalSize) {
				if err := setPTYSize(ptmx, sz.Height, sz.Width); err != nil {
					slog.Debug("failed to resize pty", "error", err)
				}
			},
			nil,
			func() {
				select {
				case <-childDone:
				default:
					hangupPTY(ptmx, cmd.Process.Pid)
					closeMaster()
				}
			},
		)
	}()

	waitErr := cmd.Wait()
	close(childDone)

	select {
	case <-outputDone:
	case <-time.After(execDrainTimeout):
		closeMaster()
		<-outputDone
	}
	closeMaster()

	_ = writer.WriteChannel(execws.ChannelError, execws.MarshalExitStatus(waitExitCode(waitErr)))
}

func runExecPipes(conn *websocket.Conn, writer *execws.Writer, params execParams) {
	defer writer.CloseNormal()

	cmd := buildExecCommand(params)
	attachProcessGroup(cmd)

	var (
		stdinPipe  io.WriteCloser
		stdoutPipe io.ReadCloser
		stderrPipe io.ReadCloser
		err        error
	)
	if params.stdin {
		if stdinPipe, err = cmd.StdinPipe(); err != nil {
			_ = writer.WriteChannel(execws.ChannelError, execws.MarshalErrorStatus(err))
			return
		}
	}
	if params.stdout {
		if stdoutPipe, err = cmd.StdoutPipe(); err != nil {
			_ = writer.WriteChannel(execws.ChannelError, execws.MarshalErrorStatus(err))
			return
		}
	}
	if params.stderr {
		if stderrPipe, err = cmd.StderrPipe(); err != nil {
			_ = writer.WriteChannel(execws.ChannelError, execws.MarshalErrorStatus(err))
			return
		}
	}

	if err := cmd.Start(); err != nil {
		_ = writer.WriteChannel(execws.ChannelError, execws.MarshalErrorStatus(err))
		return
	}

	var outWG sync.WaitGroup
	if stdoutPipe != nil {
		outWG.Go(func() { streamReaderToChannel(stdoutPipe, writer, execws.ChannelStdout) })
	}
	if stderrPipe != nil {
		outWG.Go(func() { streamReaderToChannel(stderrPipe, writer, execws.ChannelStderr) })
	}

	childDone := make(chan struct{})
	go func() {
		var closeOnce sync.Once
		closeStdin := func() {
			if stdinPipe != nil {
				closeOnce.Do(func() { _ = stdinPipe.Close() })
			}
		}
		readWSInputs(conn, params.stdin,
			func(data []byte) error {
				if stdinPipe == nil {
					return nil
				}
				_, werr := stdinPipe.Write(data)
				return werr
			},
			nil,
			closeStdin,
			func() {
				closeStdin()
				select {
				case <-childDone:
				default:
					hangupProcessGroup(cmd.Process.Pid)
				}
			},
		)
	}()

	outWG.Wait()
	waitErr := cmd.Wait()
	close(childDone)

	_ = writer.WriteChannel(execws.ChannelError, execws.MarshalExitStatus(waitExitCode(waitErr)))
}

func buildExecCommand(params execParams) *exec.Cmd {
	cmd := exec.Command(params.command[0], params.command[1:]...)
	if params.cwd != "" {
		cmd.Dir = params.cwd
	}
	if len(params.env) > 0 {
		cmd.Env = mergeEnv(os.Environ(), params.env)
	}
	return cmd
}

func mergeEnv(base []string, overrides map[string]string) []string {
	out := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		k, _, ok := strings.Cut(entry, "=")
		if ok {
			if _, overridden := overrides[k]; overridden {
				continue
			}
		}
		out = append(out, entry)
	}
	for k, v := range overrides {
		out = append(out, k+"="+v)
	}
	return out
}

func streamReaderToChannel(r io.Reader, w *execws.Writer, ch byte) {
	buf := make([]byte, 32*1024)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			if werr := w.WriteChannel(ch, buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func readWSInputs(
	conn *websocket.Conn,
	acceptStdin bool,
	onStdin func([]byte) error,
	onResize func(execws.TerminalSize),
	onHalfClose func(),
	onDisconnect func(),
) {
	stdinClosed := false
	for {
		msgType, msg, err := conn.ReadMessage()
		if err != nil {
			if onDisconnect != nil {
				onDisconnect()
			}
			return
		}
		if msgType != websocket.BinaryMessage || len(msg) == 0 {
			continue
		}
		ch := msg[0]
		payload := msg[1:]
		switch ch {
		case execws.ChannelStdin:
			if acceptStdin && !stdinClosed && len(payload) > 0 && onStdin != nil {
				if werr := onStdin(payload); werr != nil {
					stdinClosed = true
				}
			}
		case execws.ChannelResize:
			if onResize != nil && len(payload) > 0 {
				var sz execws.TerminalSize
				if json.Unmarshal(payload, &sz) == nil {
					onResize(sz)
				}
			}
		case execws.ChannelClose:
			if len(payload) >= 1 && payload[0] == execws.ChannelStdin && !stdinClosed {
				stdinClosed = true
				if onHalfClose != nil {
					onHalfClose()
				}
			}
		}
	}
}
