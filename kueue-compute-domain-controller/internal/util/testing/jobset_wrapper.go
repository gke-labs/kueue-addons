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
	batchv1 "k8s.io/api/batch/v1"
	jobset "sigs.k8s.io/jobset/api/jobset/v1alpha2"
)

// JobSetWrapper wraps a jobset.JobSet for constructing test fixtures.
type JobSetWrapper struct {
	jobset.JobSet
}

// MakeJobSet returns a new JobSetWrapper with the given name and namespace.
func MakeJobSet(name, namespace string) *JobSetWrapper {
	return &JobSetWrapper{
		Name:      name,
		Namespace: namespace,
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *JobSetWrapper) Clone() *JobSetWrapper {
	return &JobSetWrapper{
		JobSet: *w.DeepCopy(),
	}
}

// Obj returns the underlying JobSet object.
func (w *JobSetWrapper) Obj() *jobset.JobSet {
	return &w.JobSet
}

// Queue sets the Kueue LocalQueue label on the JobSet.
func (w *JobSetWrapper) Queue(queueName string) *JobSetWrapper {
	if w.Labels == nil {
		w.Labels = make(map[string]string, 1)
	}
	w.Labels[kueueQueueNameLabel] = queueName
	return w
}

// Suspend sets spec.suspend.
func (w *JobSetWrapper) Suspend(suspend bool) *JobSetWrapper {
	w.Spec.Suspend = &suspend
	return w
}

// ReplicatedJob appends a ReplicatedJob built from jobSpec.
func (w *JobSetWrapper) ReplicatedJob(name string, replicas int32, jobSpec batchv1.JobSpec) *JobSetWrapper {
	w.Spec.ReplicatedJobs = append(w.Spec.ReplicatedJobs, jobset.ReplicatedJob{
		Name:     name,
		Replicas: replicas,
		Template: batchv1.JobTemplateSpec{
			Spec: jobSpec,
		},
	})
	return w
}
