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

package ptyframe

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"sync"
	"testing"
	"testing/iotest"
)

func TestRoundTripFrames(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)

	if err := w.WriteData([]byte("hello ")); err != nil {
		t.Fatalf("WriteData 1: %v", err)
	}
	if err := w.WriteResize(42, 132); err != nil {
		t.Fatalf("WriteResize: %v", err)
	}
	if err := w.WriteData([]byte("world\x03")); err != nil {
		t.Fatalf("WriteData 2: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Trailing data after TypeClose should not be consumed.
	if err := w.WriteData([]byte("after-close")); err != nil {
		t.Fatalf("WriteData after close: %v", err)
	}

	var gotData bytes.Buffer
	type size struct{ rows, cols uint16 }
	var gotSizes []size

	// Wrap with OneByteReader to ensure partial reads across frame boundaries work.
	err := DecodeLoop(iotest.OneByteReader(&buf), func(p []byte) error {
		_, err := gotData.Write(p)
		return err
	}, func(rows, cols uint16) error {
		gotSizes = append(gotSizes, size{rows, cols})
		return nil
	})
	if err != nil {
		t.Fatalf("DecodeLoop: %v", err)
	}
	if got := gotData.String(); got != "hello world\x03" {
		t.Errorf("data = %q, want %q", got, "hello world\x03")
	}
	wantSizes := []size{{42, 132}}
	if !reflect.DeepEqual(gotSizes, wantSizes) {
		t.Errorf("resizes = %v, want %v", gotSizes, wantSizes)
	}
}

func TestWriteDataSplitsLargePayloads(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)

	big := bytes.Repeat([]byte("a"), MaxPayload*2+17)
	if err := w.WriteData(big); err != nil {
		t.Fatalf("WriteData: %v", err)
	}
	if err := w.WriteData(nil); err != nil {
		t.Fatalf("WriteData(nil): %v", err)
	}

	var got bytes.Buffer
	if err := DecodeLoop(&buf, func(p []byte) error {
		_, err := got.Write(p)
		return err
	}, nil); err != nil {
		t.Fatalf("DecodeLoop: %v", err)
	}
	if !bytes.Equal(got.Bytes(), big) {
		t.Errorf("decoded %d bytes, want %d", got.Len(), len(big))
	}
}

func TestConcurrentWritesStayValid(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 50 {
				if j%10 == 0 {
					_ = w.WriteResize(uint16(20+id), uint16(80+j))
				}
				_ = w.WriteData([]byte("keystroke"))
			}
		}(i)
	}
	wg.Wait()
	_ = w.Close()

	var totalBytes, resizeCount int
	if err := DecodeLoop(&buf, func(p []byte) error {
		totalBytes += len(p)
		return nil
	}, func(rows, cols uint16) error {
		resizeCount++
		return nil
	}); err != nil {
		t.Fatalf("DecodeLoop: %v", err)
	}
	if totalBytes != 8*50*len("keystroke") {
		t.Errorf("totalBytes = %d, want %d", totalBytes, 8*50*len("keystroke"))
	}
	if resizeCount != 8*5 {
		t.Errorf("resizeCount = %d, want %d", resizeCount, 8*5)
	}
}

func TestDecodeErrors(t *testing.T) {
	t.Run("truncated header", func(t *testing.T) {
		err := DecodeLoop(bytes.NewReader([]byte{TypeData, 0}), nil, nil)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("got %v, want ErrUnexpectedEOF", err)
		}
	})
	t.Run("oversized payload", func(t *testing.T) {
		err := DecodeLoop(bytes.NewReader([]byte{TypeData, 0xff, 0xff}), nil, nil)
		if err == nil {
			t.Fatal("expected error for oversized payload")
		}
	})
	t.Run("bad resize payload size", func(t *testing.T) {
		err := DecodeLoop(bytes.NewReader([]byte{TypeResize, 0, 2, 1, 2}), nil, nil)
		if err == nil {
			t.Fatal("expected error for malformed resize payload")
		}
	})
	t.Run("unknown frame type", func(t *testing.T) {
		err := DecodeLoop(bytes.NewReader([]byte{99, 0, 0}), nil, nil)
		if err == nil {
			t.Fatal("expected error for unknown frame type")
		}
	})
}
