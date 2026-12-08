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
	"errors"
	"fmt"
	"strings"
	"unicode"

	"k8s.io/apimachinery/pkg/util/sets"
)

const containersAnnotationSeparator = ","

var (
	errEmptyContainersAnnotation = errors.New("must not be empty")
	errEmptyContainerName        = errors.New("empty container name")
	errWhitespaceContainerName   = errors.New("container name must not contain whitespace")
	errDuplicateContainerName    = errors.New("duplicate container name")
)

// FormatContainersAnnotation formats container names for PodContainersAnnotation.
// The containers slice must be non-empty, because ParseContainersAnnotation rejects
// the empty string. The caller, selectManagedPodSets in
// internal/controller/workload_controller.go, skips a PodSet that has no managed
// container. The function does not validate the names. Kueue does not validate
// container names in a Workload, so a name that is empty or that contains a comma
// or whitespace gives a value that ParseContainersAnnotation rejects, and the
// webhook then rejects the Pod. The API server rejects a Pod with such a container
// name in any case.
func FormatContainersAnnotation(containers []string) string {
	return strings.Join(containers, containersAnnotationSeparator)
}

// ParseContainersAnnotation parses the comma-separated container names from
// PodContainersAnnotation. It rejects empty strings, empty segments, any
// whitespace, and duplicate names.
func ParseContainersAnnotation(raw string) ([]string, error) {
	if raw == "" {
		return nil, errEmptyContainersAnnotation
	}

	parts := strings.Split(raw, containersAnnotationSeparator)
	names := make([]string, 0, len(parts))
	seen := sets.New[string]()
	for i, part := range parts {
		if part == "" {
			return nil, fmt.Errorf("%w at position %d", errEmptyContainerName, i+1)
		}
		if strings.ContainsFunc(part, unicode.IsSpace) {
			return nil, fmt.Errorf("%w: %q", errWhitespaceContainerName, part)
		}
		if seen.Has(part) {
			return nil, fmt.Errorf("%w: %q", errDuplicateContainerName, part)
		}
		seen.Insert(part)
		names = append(names, part)
	}
	return names, nil
}
