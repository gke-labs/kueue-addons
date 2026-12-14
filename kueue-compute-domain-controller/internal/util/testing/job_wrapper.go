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
	"slices"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

const kueueQueueNameLabel = "kueue.x-k8s.io/queue-name"

// JobWrapper wraps a batchv1.Job for constructing test fixtures.
type JobWrapper struct {
	batchv1.Job
}

// MakeJob returns a new JobWrapper with RestartPolicy=Never by default.
func MakeJob(name, namespace string) *JobWrapper {
	return &JobWrapper{
		Name:      name,
		Namespace: namespace,
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
				},
			},
		},
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *JobWrapper) Clone() *JobWrapper {
	return &JobWrapper{
		Job: *w.DeepCopy(),
	}
}

// Obj returns the underlying Job object.
func (w *JobWrapper) Obj() *batchv1.Job {
	return &w.Job
}

// Queue sets the Kueue LocalQueue label on the Job.
func (w *JobWrapper) Queue(queueName string) *JobWrapper {
	if w.Labels == nil {
		w.Labels = make(map[string]string, 1)
	}
	w.Labels[kueueQueueNameLabel] = queueName
	return w
}

// Suspend sets spec.suspend.
func (w *JobWrapper) Suspend(suspend bool) *JobWrapper {
	w.Spec.Suspend = &suspend
	return w
}

// Parallelism sets spec.parallelism.
func (w *JobWrapper) Parallelism(n int32) *JobWrapper {
	w.Spec.Parallelism = &n
	return w
}

// Completions sets spec.completions.
func (w *JobWrapper) Completions(n int32) *JobWrapper {
	w.Spec.Completions = &n
	return w
}

// Container appends a container with the given resource requests and limits.
func (w *JobWrapper) Container(name string, requests, limits corev1.ResourceList) *JobWrapper {
	w.Spec.Template.Spec.Containers = append(w.Spec.Template.Spec.Containers, corev1.Container{
		Name:  name,
		Image: defaultContainerImage,
		Resources: corev1.ResourceRequirements{
			Requests: requests,
			Limits:   limits,
		},
	})
	return w
}

// InitContainer appends an init container with the given resource requests and limits.
func (w *JobWrapper) InitContainer(name string, requests, limits corev1.ResourceList) *JobWrapper {
	w.Spec.Template.Spec.InitContainers = append(w.Spec.Template.Spec.InitContainers, corev1.Container{
		Name:  name,
		Image: defaultContainerImage,
		Resources: corev1.ResourceRequirements{
			Requests: requests,
			Limits:   limits,
		},
	})
	return w
}

// PodAnnotation sets an annotation on spec.template.metadata.annotations.
func (w *JobWrapper) PodAnnotation(key, value string) *JobWrapper {
	if w.Spec.Template.Annotations == nil {
		w.Spec.Template.Annotations = make(map[string]string, 1)
	}
	w.Spec.Template.Annotations[key] = value
	return w
}

// TerminationGracePeriod sets spec.template.spec.terminationGracePeriodSeconds.
func (w *JobWrapper) TerminationGracePeriod(seconds int64) *JobWrapper {
	w.Spec.Template.Spec.TerminationGracePeriodSeconds = &seconds
	return w
}

// Image sets the image of every init container and container already added to the Job template.
func (w *JobWrapper) Image(image string) *JobWrapper {
	for _, containers := range [][]corev1.Container{
		w.Spec.Template.Spec.InitContainers,
		w.Spec.Template.Spec.Containers,
	} {
		for i := range containers {
			containers[i].Image = image
		}
	}
	return w
}

// Command sets the command of every container already added to the Job template.
func (w *JobWrapper) Command(command ...string) *JobWrapper {
	for i := range w.Spec.Template.Spec.Containers {
		w.Spec.Template.Spec.Containers[i].Command = slices.Clone(command)
	}
	return w
}

// PriorityClass sets spec.template.spec.priorityClassName.
func (w *JobWrapper) PriorityClass(name string) *JobWrapper {
	w.Spec.Template.Spec.PriorityClassName = name
	return w
}
