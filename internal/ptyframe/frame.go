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

// Package ptyframe encodes and decodes multiplexed terminal input and window
// resize events over a single byte stream between `ax ssh` and `ax-runner pty`.
//
// Frame wire format:
//
//	[type: 1 byte][length: uint16 big-endian][payload: length bytes]
package ptyframe

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
)

const (
	// TypeData carries raw terminal input bytes.
	TypeData byte = 0
	// TypeResize carries a 4-byte [rows uint16, cols uint16] window size update.
	TypeResize byte = 1
	// TypeClose signals end of terminal input without closing the remote PTY.
	TypeClose byte = 2

	// MaxPayload is the maximum payload size of a single frame.
	MaxPayload = 32 * 1024

	headerSize = 3
	resizeSize = 4
)

// Writer safely encodes data, resize, and close frames to an underlying writer
// from concurrent goroutines.
type Writer struct {
	mu sync.Mutex
	w  io.Writer
}

// NewWriter returns a Writer that emits ptyframe messages to w.
func NewWriter(w io.Writer) *Writer {
	return &Writer{w: w}
}

// WriteData writes p as one or more TypeData frames.
func (w *Writer) WriteData(p []byte) error {
	for len(p) > 0 {
		chunk := p
		if len(chunk) > MaxPayload {
			chunk = chunk[:MaxPayload]
		}
		if err := w.writeFrame(TypeData, chunk); err != nil {
			return err
		}
		p = p[len(chunk):]
	}
	return nil
}

// WriteResize writes a TypeResize frame carrying rows and cols.
func (w *Writer) WriteResize(rows, cols uint16) error {
	var payload [resizeSize]byte
	binary.BigEndian.PutUint16(payload[0:2], rows)
	binary.BigEndian.PutUint16(payload[2:4], cols)
	return w.writeFrame(TypeResize, payload[:])
}

// Close writes a TypeClose frame signaling end of input.
func (w *Writer) Close() error {
	return w.writeFrame(TypeClose, nil)
}

func (w *Writer) writeFrame(typ byte, payload []byte) error {
	if len(payload) > MaxPayload {
		return fmt.Errorf("ptyframe payload size %d exceeds max %d", len(payload), MaxPayload)
	}
	buf := make([]byte, headerSize+len(payload))
	buf[0] = typ
	binary.BigEndian.PutUint16(buf[1:3], uint16(len(payload)))
	copy(buf[headerSize:], payload)

	w.mu.Lock()
	defer w.mu.Unlock()
	_, err := w.w.Write(buf)
	return err
}

// DecodeLoop reads frames from r until EOF or TypeClose, invoking onData and
// onResize for each decoded frame.
func DecodeLoop(r io.Reader, onData func([]byte) error, onResize func(rows, cols uint16) error) error {
	var hdr [headerSize]byte
	payload := make([]byte, MaxPayload)

	for {
		_, err := io.ReadFull(r, hdr[:])
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}

		typ := hdr[0]
		n := int(binary.BigEndian.Uint16(hdr[1:3]))
		if n > MaxPayload {
			return fmt.Errorf("ptyframe length %d exceeds max %d", n, MaxPayload)
		}
		if n > 0 {
			if _, err := io.ReadFull(r, payload[:n]); err != nil {
				return err
			}
		}

		switch typ {
		case TypeData:
			if n > 0 && onData != nil {
				if err := onData(payload[:n]); err != nil {
					return err
				}
			}
		case TypeResize:
			if n != resizeSize {
				return fmt.Errorf("ptyframe resize payload length = %d, want %d", n, resizeSize)
			}
			if onResize != nil {
				rows := binary.BigEndian.Uint16(payload[0:2])
				cols := binary.BigEndian.Uint16(payload[2:4])
				if err := onResize(rows, cols); err != nil {
					return err
				}
			}
		case TypeClose:
			return nil
		default:
			return fmt.Errorf("unknown ptyframe type %d", typ)
		}
	}
}
