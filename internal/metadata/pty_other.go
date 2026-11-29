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

//go:build !linux

package metadata

import (
	"errors"
	"os"
	"os/exec"
)

func ptySupported() bool { return false }

func openPTY() (*os.File, *os.File, error) {
	return nil, nil, errors.New("pty allocation is only supported on Linux")
}

func setPTYSize(*os.File, uint16, uint16) error { return nil }
func attachPTYAttrs(*exec.Cmd)                  {}
func attachProcessGroup(*exec.Cmd)              {}
func hangupPTY(*os.File, int)                   {}
func hangupProcessGroup(int)                    {}

func waitExitCode(waitErr error) int {
	if waitErr == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		return exitErr.ExitCode()
	}
	return 1
}
