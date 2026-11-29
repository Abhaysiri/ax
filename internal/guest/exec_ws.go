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

package guest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"

	"github.com/google/ax/internal/execws"
	"github.com/gorilla/websocket"
)

const wsPingInterval = 30 * time.Second

// TerminalSize holds window dimensions for a PTY session.
type TerminalSize struct {
	Rows uint16
	Cols uint16
}

// ExecWSOptions holds parameters for running a command over the
// v5.channel.k8s.io WebSocket exec subprotocol.
type ExecWSOptions struct {
	Command     []string
	Cwd         string
	Env         map[string]string
	TTY         bool
	InitialSize TerminalSize
	Stdin       io.Reader
	Stdout      io.Writer
	Stderr      io.Writer
	Resize      <-chan TerminalSize
}

// ExecWS runs a command via the guest's WebSocket /exec endpoint using the
// v5.channel.k8s.io subprotocol, streaming I/O, resize updates, and half-close.
func (c *Client) ExecWS(ctx context.Context, opts ExecWSOptions) (int, error) {
	if len(opts.Command) == 0 {
		return 1, errors.New("exec: command cannot be empty")
	}

	wsURL := c.buildExecWSURL(opts)
	headers := http.Header{}
	if c.targetActor != "" {
		headers.Set("ate-target-actor", c.targetActor)
	}

	dialer := websocket.Dialer{
		Subprotocols: []string{execws.Subprotocol},
	}
	if c.tlsConfig != nil {
		// WebSocket upgrade requires HTTP/1.1 rather than HTTP/2 ALPN negotiation.
		tlsCfg := c.tlsConfig.Clone()
		tlsCfg.NextProtos = []string{"http/1.1"}
		dialer.TLSClientConfig = tlsCfg
	}

	conn, resp, err := dialer.DialContext(ctx, wsURL, headers)
	if err != nil {
		if resp != nil {
			defer resp.Body.Close()
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
			if len(body) > 0 {
				return 1, fmt.Errorf("connecting to exec websocket (%s): %w: %s", resp.Status, err, string(body))
			}
			return 1, fmt.Errorf("connecting to exec websocket (%s): %w", resp.Status, err)
		}
		return 1, fmt.Errorf("connecting to exec websocket: %w", err)
	}
	if conn.Subprotocol() != execws.Subprotocol {
		_ = conn.Close()
		return 1, fmt.Errorf("server negotiated subprotocol %q, want %q", conn.Subprotocol(), execws.Subprotocol)
	}

	sessionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer conn.Close()

	go func() {
		<-sessionCtx.Done()
		_ = conn.Close()
	}()

	writer := execws.NewWriter(conn)
	go keepaliveWSClient(sessionCtx, writer)

	if opts.Stdin != nil {
		go forwardWSStdin(sessionCtx, opts.Stdin, writer)
	}
	if opts.Resize != nil {
		go forwardWSResize(sessionCtx, opts.Resize, writer)
	}

	for {
		msgType, msg, readErr := conn.ReadMessage()
		if readErr != nil {
			if sessionCtx.Err() != nil {
				return 1, sessionCtx.Err()
			}
			return 1, fmt.Errorf("reading exec websocket stream: %w", readErr)
		}
		if msgType != websocket.BinaryMessage || len(msg) == 0 {
			continue
		}

		ch := msg[0]
		payload := msg[1:]
		switch ch {
		case execws.ChannelStdout:
			if len(payload) > 0 && opts.Stdout != nil {
				_, _ = opts.Stdout.Write(payload)
			}
		case execws.ChannelStderr:
			if len(payload) > 0 && opts.Stderr != nil {
				_, _ = opts.Stderr.Write(payload)
			}
		case execws.ChannelError:
			return execws.ParseStatus(payload)
		}
	}
}

func (c *Client) buildExecWSURL(opts ExecWSOptions) string {
	scheme := "ws"
	if c.tlsConfig != nil {
		scheme = "wss"
	}

	q := url.Values{}
	for _, arg := range opts.Command {
		q.Add("command", arg)
	}
	if opts.TTY {
		q.Set("tty", "true")
		if opts.InitialSize.Rows > 0 && opts.InitialSize.Cols > 0 {
			q.Set("rows", strconv.FormatUint(uint64(opts.InitialSize.Rows), 10))
			q.Set("cols", strconv.FormatUint(uint64(opts.InitialSize.Cols), 10))
		}
	}
	if opts.Stdin != nil {
		q.Set("stdin", "true")
	}
	if opts.Stdout != nil {
		q.Set("stdout", "true")
	}
	if opts.Stderr != nil && !opts.TTY {
		q.Set("stderr", "true")
	}
	if opts.Cwd != "" {
		q.Set("cwd", opts.Cwd)
	}
	if len(opts.Env) > 0 {
		keys := make([]string, 0, len(opts.Env))
		for k := range opts.Env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			q.Add("env", k+"="+opts.Env[k])
		}
	}

	u := url.URL{
		Scheme:   scheme,
		Host:     c.target,
		Path:     execws.ExecPath,
		RawQuery: q.Encode(),
	}
	return u.String()
}

func keepaliveWSClient(ctx context.Context, w *execws.Writer) {
	ticker := time.NewTicker(wsPingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.WritePing(); err != nil {
				return
			}
		}
	}
}

func forwardWSStdin(ctx context.Context, r io.Reader, w *execws.Writer) {
	buf := make([]byte, 32*1024)
	for {
		if ctx.Err() != nil {
			return
		}
		n, readErr := r.Read(buf)
		if n > 0 {
			if err := w.WriteChannel(execws.ChannelStdin, buf[:n]); err != nil {
				return
			}
		}
		if readErr != nil {
			_ = w.WriteClose(execws.ChannelStdin)
			return
		}
	}
}

func forwardWSResize(ctx context.Context, resize <-chan TerminalSize, w *execws.Writer) {
	for {
		select {
		case <-ctx.Done():
			return
		case sz, ok := <-resize:
			if !ok {
				return
			}
			if err := w.WriteResize(sz.Rows, sz.Cols); err != nil {
				return
			}
		}
	}
}
