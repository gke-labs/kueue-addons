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
	"github.com/google/go-cmp/cmp/cmpopts"
)

const (
	testContainerInitGPU = "init-gpu"
	testContainerTrainer = "trainer"
	testContainerWorker1 = "worker-1"
)

func TestFormatContainersAnnotation(t *testing.T) {
	testCases := map[string]struct {
		containers []string
		want       string
	}{
		"empty slice": {
			containers: nil,
			want:       "",
		},
		"formats single container": {
			containers: []string{testContainerTrainer},
			want:       testContainerTrainer,
		},
		"multiple containers preserve order": {
			containers: []string{testContainerInitGPU, testContainerTrainer, testContainerWorker1},
			want:       "init-gpu,trainer,worker-1",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := FormatContainersAnnotation(tc.containers)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("unexpected FormatContainersAnnotation() result (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestParseContainersAnnotation(t *testing.T) {
	testCases := map[string]struct {
		raw     string
		want    []string
		wantErr error
	}{
		"parses single container": {
			raw:  testContainerTrainer,
			want: []string{testContainerTrainer},
		},
		"multiple containers preserve order": {
			raw:  "init-gpu,trainer,worker-1",
			want: []string{testContainerInitGPU, testContainerTrainer, testContainerWorker1},
		},
		"empty string": {
			raw:     "",
			wantErr: errEmptyContainersAnnotation,
		},
		"whitespace only": {
			raw:     "   ",
			wantErr: errWhitespaceContainerName,
		},
		"leading comma": {
			raw:     ",trainer",
			wantErr: errEmptyContainerName,
		},
		"trailing comma": {
			raw:     "trainer,",
			wantErr: errEmptyContainerName,
		},
		"consecutive commas": {
			raw:     "trainer,,worker",
			wantErr: errEmptyContainerName,
		},
		"only comma": {
			raw:     ",",
			wantErr: errEmptyContainerName,
		},
		"leading space on container name": {
			raw:     " trainer",
			wantErr: errWhitespaceContainerName,
		},
		"trailing space on container name": {
			raw:     "trainer ",
			wantErr: errWhitespaceContainerName,
		},
		"space after comma": {
			raw:     "trainer, worker",
			wantErr: errWhitespaceContainerName,
		},
		"space inside container name": {
			raw:     "gpu trainer",
			wantErr: errWhitespaceContainerName,
		},
		"tab inside container name": {
			raw:     "trainer\t1",
			wantErr: errWhitespaceContainerName,
		},
		"newline inside container name": {
			raw:     "trainer\nworker",
			wantErr: errWhitespaceContainerName,
		},
		"duplicate consecutive container names": {
			raw:     "trainer,trainer",
			wantErr: errDuplicateContainerName,
		},
		"duplicate non-consecutive container names": {
			raw:     "init-gpu,trainer,init-gpu",
			wantErr: errDuplicateContainerName,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got, gotErr := ParseContainersAnnotation(tc.raw)
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected ParseContainersAnnotation() error (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("unexpected ParseContainersAnnotation() names (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestContainersAnnotationRoundTrip(t *testing.T) {
	testCases := map[string]struct {
		containers []string
	}{
		"round-trips single container": {
			containers: []string{testContainerTrainer},
		},
		"init and regular containers": {
			containers: []string{testContainerInitGPU, testContainerTrainer, "sidecar-gpu"},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			formatted := FormatContainersAnnotation(tc.containers)
			got, err := ParseContainersAnnotation(formatted)
			if diff := cmp.Diff(error(nil), err, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected ParseContainersAnnotation() error (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.containers, got); diff != "" {
				t.Errorf("unexpected round-trip container names (-want,+got):\n%s", diff)
			}
		})
	}
}
