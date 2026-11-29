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

package runner

import (
	"io"
	"os"
)

const (
	defaultPTYRows uint16 = 24
	defaultPTYCols uint16 = 80
)

// PTYOptions configures running a command attached to a newly allocated
// pseudo-terminal inside the task container.
type PTYOptions struct {
	Command []string
	Rows    uint16
	Cols    uint16
	Term    string
	// Framed expects ptyframe-encoded packets on Stdin so data and window-size
	// updates can share the input stream.
	Framed  bool
	Stdin   io.Reader
	Stdout  io.Writer
	Signals <-chan os.Signal
}
