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

// Package execws implements the Kubernetes v5.channel.k8s.io WebSocket exec
// subprotocol for interactive terminal sessions and half-closed streams.
package execws

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	// Subprotocol is the Kubernetes v5 WebSocket exec subprotocol supporting
	// multiplexed stdio, resize, status, and half-close frames.
	Subprotocol = "v5.channel.k8s.io"

	// ExecPath is the HTTP path on metadata.Server for WebSocket exec sessions.
	ExecPath = "/exec"

	// ChannelStdin carries client-to-process stdin bytes.
	ChannelStdin byte = 0
	// ChannelStdout carries process-to-client stdout (and PTY) bytes.
	ChannelStdout byte = 1
	// ChannelStderr carries process-to-client stderr bytes when tty is false.
	ChannelStderr byte = 2
	// ChannelError carries the final JSON Status message on process exit.
	ChannelError byte = 3
	// ChannelResize carries client-to-server JSON TerminalSize resize frames.
	ChannelResize byte = 4
	// ChannelClose carries a 1-byte target channel ID for stream half-close.
	ChannelClose byte = 255
)

// TerminalSize matches the Kubernetes remotecommand resize JSON payload.
type TerminalSize struct {
	Width  uint16 `json:"Width"`
	Height uint16 `json:"Height"`
}

// Status mirrors Kubernetes metav1.Status fields used on ChannelError (3).
type Status struct {
	Status  string         `json:"status"`
	Message string         `json:"message,omitempty"`
	Reason  string         `json:"reason,omitempty"`
	Details *StatusDetails `json:"details,omitempty"`
}

// StatusDetails holds causes for a non-zero exit code on ChannelError.
type StatusDetails struct {
	Causes []StatusCause `json:"causes,omitempty"`
}

// StatusCause describes an individual exit status cause.
type StatusCause struct {
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// MarshalExitStatus encodes a process exit code in the Kubernetes Status JSON format.
func MarshalExitStatus(exitCode int) []byte {
	if exitCode == 0 {
		b, _ := json.Marshal(Status{Status: "Success"})
		return b
	}
	b, _ := json.Marshal(Status{
		Status:  "Failure",
		Message: fmt.Sprintf("command terminated with exit code %d", exitCode),
		Reason:  "NonZeroExitCode",
		Details: &StatusDetails{
			Causes: []StatusCause{{
				Reason:  "ExitCode",
				Message: strconv.Itoa(exitCode),
			}},
		},
	})
	return b
}

// MarshalErrorStatus encodes a process start or execution error on ChannelError.
func MarshalErrorStatus(err error) []byte {
	b, _ := json.Marshal(Status{
		Status:  "Failure",
		Message: err.Error(),
		Reason:  "InternalError",
	})
	return b
}

// ParseStatus decodes a ChannelError JSON payload and returns the process exit
// code or an error if the session failed without an exit code.
func ParseStatus(data []byte) (int, error) {
	var st Status
	if err := json.Unmarshal(data, &st); err != nil {
		return 1, fmt.Errorf("decoding exec status: %w", err)
	}
	if st.Status == "Success" {
		return 0, nil
	}
	if st.Details != nil {
		for _, c := range st.Details.Causes {
			if c.Reason == "ExitCode" {
				code, err := strconv.Atoi(c.Message)
				if err == nil {
					return code, nil
				}
			}
		}
	}
	if st.Message != "" {
		return 1, errors.New(st.Message)
	}
	return 1, errors.New("remote command failed")
}

// Writer serializes writes onto a gorilla WebSocket connection.
type Writer struct {
	mu   sync.Mutex
	conn *websocket.Conn
}

// NewWriter wraps conn for concurrent channel writes.
func NewWriter(conn *websocket.Conn) *Writer {
	return &Writer{conn: conn}
}

// WriteChannel sends a binary message prefixed by ch.
func (w *Writer) WriteChannel(ch byte, payload []byte) error {
	msg := make([]byte, 1+len(payload))
	msg[0] = ch
	copy(msg[1:], payload)

	w.mu.Lock()
	defer w.mu.Unlock()
	return w.conn.WriteMessage(websocket.BinaryMessage, msg)
}

// WriteClose sends a v5 half-close frame for targetChannel.
func (w *Writer) WriteClose(targetChannel byte) error {
	return w.WriteChannel(ChannelClose, []byte{targetChannel})
}

// WriteResize sends a ChannelResize JSON payload.
func (w *Writer) WriteResize(rows, cols uint16) error {
	b, err := json.Marshal(TerminalSize{Width: cols, Height: rows})
	if err != nil {
		return err
	}
	return w.WriteChannel(ChannelResize, b)
}

// WritePing sends a WebSocket control ping frame.
func (w *Writer) WritePing() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
}

// CloseNormal sends a normal WebSocket close control frame and closes conn.
func (w *Writer) CloseNormal() {
	w.mu.Lock()
	_ = w.conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
		time.Now().Add(time.Second),
	)
	w.mu.Unlock()
	_ = w.conn.Close()
}
