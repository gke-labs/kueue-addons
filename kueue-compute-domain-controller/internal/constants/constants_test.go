/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package constants

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/api/validate/content"
)

type keyFormat int

const (
	formatLabelKey keyFormat = iota
	formatDNS1123Label
)

func TestConstants(t *testing.T) {
	testCases := map[string]struct {
		got    string
		want   string
		format keyFormat
	}{
		"controller name": {
			got:    ControllerName,
			want:   "kueue-addons.gke.io/compute-domain",
			format: formatLabelKey,
		},
		"pod compute domain label": {
			got:    PodComputeDomainLabel,
			want:   "compute-domain.kueue-addons.gke.io/name",
			format: formatLabelKey,
		},
		"pod containers annotation": {
			got:    PodContainersAnnotation,
			want:   "compute-domain.kueue-addons.gke.io/containers",
			format: formatLabelKey,
		},
		"workload UID label": {
			got:    WorkloadUIDLabel,
			want:   "compute-domain.kueue-addons.gke.io/workload-uid",
			format: formatLabelKey,
		},
		"activated annotation": {
			got:    ActivatedAnnotation,
			want:   "compute-domain.kueue-addons.gke.io/activated",
			format: formatLabelKey,
		},
		"teardown started-at annotation": {
			got:    TeardownStartedAtAnnotation,
			want:   "compute-domain.kueue-addons.gke.io/teardown-started-at",
			format: formatLabelKey,
		},
		"pod resource claim name": {
			got:    PodResourceClaimName,
			want:   "kueue-addons-compute-domain-channel",
			format: formatDNS1123Label,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			if diff := cmp.Diff(tc.want, tc.got); diff != "" {
				t.Errorf("unexpected constant value (-want,+got):\n%s", diff)
			}

			var errs []string
			switch tc.format {
			case formatLabelKey:
				errs = content.IsLabelKey(tc.got)
			case formatDNS1123Label:
				errs = content.IsDNS1123Label(tc.got)
			}
			if diff := cmp.Diff([]string(nil), errs); diff != "" {
				t.Errorf("unexpected Kubernetes format validation errors for %q (-want,+got):\n%s", tc.got, diff)
			}
		})
	}
}
