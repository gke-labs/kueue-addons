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

package testing

import (
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// AdmissionCheckWrapper wraps a kueue.AdmissionCheck for constructing test fixtures.
type AdmissionCheckWrapper struct {
	kueue.AdmissionCheck
}

// MakeAdmissionCheck returns a new AdmissionCheckWrapper with the given name.
func MakeAdmissionCheck(name string) *AdmissionCheckWrapper {
	return &AdmissionCheckWrapper{
		Name: name,
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *AdmissionCheckWrapper) Clone() *AdmissionCheckWrapper {
	return &AdmissionCheckWrapper{
		AdmissionCheck: *w.DeepCopy(),
	}
}

// Obj returns the underlying AdmissionCheck object.
func (w *AdmissionCheckWrapper) Obj() *kueue.AdmissionCheck {
	return &w.AdmissionCheck
}

// ControllerName sets spec.controllerName.
func (w *AdmissionCheckWrapper) ControllerName(name string) *AdmissionCheckWrapper {
	w.Spec.ControllerName = name
	return w
}

// Parameters sets spec.parameters.
func (w *AdmissionCheckWrapper) Parameters(apiGroup, kind, name string) *AdmissionCheckWrapper {
	w.Spec.Parameters = &kueue.AdmissionCheckParametersReference{
		APIGroup: apiGroup,
		Kind:     kind,
		Name:     name,
	}
	return w
}

// Generation sets metadata.generation.
func (w *AdmissionCheckWrapper) Generation(generation int64) *AdmissionCheckWrapper {
	w.AdmissionCheck.Generation = generation
	return w
}

// DeletionTimestamp sets metadata.deletionTimestamp.
func (w *AdmissionCheckWrapper) DeletionTimestamp(t time.Time) *AdmissionCheckWrapper {
	ts := metav1.NewTime(t)
	w.AdmissionCheck.DeletionTimestamp = &ts
	return w
}

// Finalizers sets metadata.finalizers.
func (w *AdmissionCheckWrapper) Finalizers(finalizers ...string) *AdmissionCheckWrapper {
	w.AdmissionCheck.Finalizers = finalizers
	return w
}

// Condition sets or updates a status condition on the AdmissionCheck.
func (w *AdmissionCheckWrapper) Condition(cond metav1.Condition) *AdmissionCheckWrapper {
	apimeta.SetStatusCondition(&w.Status.Conditions, cond)
	return w
}
