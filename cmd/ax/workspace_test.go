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

package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
)

func TestDescribeWorkspaceProfile_SnapshotFidelity(t *testing.T) {
	var out bytes.Buffer
	describeWorkspaceProfile(&out, &v1alpha1.Profile{Image: "img@sha256:abc"})
	if strings.Contains(out.String(), "Snapshot:") {
		t.Errorf("describe of a profile without snapshotFidelity shows it:\n%s", out.String())
	}

	out.Reset()
	describeWorkspaceProfile(&out, &v1alpha1.Profile{Image: "img@sha256:abc", SnapshotFidelity: ateapipb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY})
	if !strings.Contains(out.String(), "Snapshot:     MEMORY\n") {
		t.Errorf("describe output has no Snapshot: MEMORY line:\n%s", out.String())
	}
}
