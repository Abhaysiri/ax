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

package execws

import (
	"errors"
	"testing"
)

func TestStatusRoundTrip(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		code, err := ParseStatus(MarshalExitStatus(0))
		if err != nil || code != 0 {
			t.Fatalf("ParseStatus = (%d, %v), want (0, nil)", code, err)
		}
	})

	t.Run("non-zero exit code", func(t *testing.T) {
		code, err := ParseStatus(MarshalExitStatus(17))
		if err != nil || code != 17 {
			t.Fatalf("ParseStatus = (%d, %v), want (17, nil)", code, err)
		}
	})

	t.Run("internal error", func(t *testing.T) {
		code, err := ParseStatus(MarshalErrorStatus(errors.New("exec failed")))
		if err == nil || code != 1 {
			t.Fatalf("ParseStatus = (%d, %v), want (1, err)", code, err)
		}
	})
}
