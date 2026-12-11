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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// StatusApplyRecorder intercepts fake client write verbs to enforce SSA-only status writes
// and capture the typed ApplyConfiguration payload for assertions.
// Fields are protected by mu during interceptor callbacks; tests only read them after all
// synchronous Reconcile calls return (async callers would need locked accessors).
type StatusApplyRecorder[T runtime.ApplyConfiguration] struct {
	mu                sync.Mutex
	ApplyErr          error
	OnApply           func(T)
	ApplyCount        int
	FieldOwner        string
	FieldOwners       []string
	Force             bool
	Forces            []bool
	LastApplied       T
	Applied           []T
	UnexpectedWriteOp string
}

// InterceptorFuncs returns controller-runtime fake client interceptors that reject non-SSA
// writes and record each status ApplyConfiguration snapshot.
func (r *StatusApplyRecorder[T]) InterceptorFuncs() interceptor.Funcs {
	return interceptor.Funcs{
		Update: func(
			_ context.Context,
			_ client.WithWatch,
			_ client.Object,
			_ ...client.UpdateOption,
		) error {
			r.mu.Lock()
			r.UnexpectedWriteOp = "Update"
			r.mu.Unlock()
			return errors.New("unexpected Update call")
		},
		SubResourceUpdate: func(
			_ context.Context,
			_ client.Client,
			_ string,
			_ client.Object,
			_ ...client.SubResourceUpdateOption,
		) error {
			r.mu.Lock()
			r.UnexpectedWriteOp = "SubResourceUpdate"
			r.mu.Unlock()
			return errors.New("unexpected SubResourceUpdate call")
		},
		SubResourcePatch: func(
			_ context.Context,
			_ client.Client,
			_ string,
			_ client.Object,
			_ client.Patch,
			_ ...client.SubResourcePatchOption,
		) error {
			r.mu.Lock()
			r.UnexpectedWriteOp = "SubResourcePatch"
			r.mu.Unlock()
			return errors.New("unexpected SubResourcePatch call")
		},
		SubResourceApply: func(
			ctx context.Context,
			c client.Client,
			subResourceName string,
			obj runtime.ApplyConfiguration,
			opts ...client.SubResourceApplyOption,
		) error {
			if subResourceName != "status" {
				r.mu.Lock()
				r.UnexpectedWriteOp = fmt.Sprintf("SubResourceApply(%s)", subResourceName)
				r.mu.Unlock()
				return fmt.Errorf("unexpected SubResourceApply on subresource %q", subResourceName)
			}
			typed, ok := obj.(T)
			if !ok {
				r.mu.Lock()
				r.UnexpectedWriteOp = fmt.Sprintf("SubResourceApply(%T)", obj)
				r.mu.Unlock()
				return fmt.Errorf("unexpected ApplyConfiguration type %T", obj)
			}
			applyOpts := (&client.SubResourceApplyOptions{}).ApplyOpts(opts)
			// Snapshot the outgoing ApplyConfiguration before fake.Client.Apply mutates
			// the pointer in-place with the server response (spec and bumped resourceVersion).
			data, err := json.Marshal(typed)
			if err != nil {
				return fmt.Errorf("marshaling ApplyConfiguration snapshot: %w", err)
			}
			var snapshot T
			if err := json.Unmarshal(data, &snapshot); err != nil {
				return fmt.Errorf("unmarshaling ApplyConfiguration snapshot: %w", err)
			}

			r.mu.Lock()
			r.ApplyCount++
			r.FieldOwner = applyOpts.FieldManager
			r.FieldOwners = append(r.FieldOwners, applyOpts.FieldManager)
			force := applyOpts.Force != nil && *applyOpts.Force
			r.Force = force
			r.Forces = append(r.Forces, force)
			r.LastApplied = snapshot
			r.Applied = append(r.Applied, snapshot)
			onApply := r.OnApply
			applyErr := r.ApplyErr
			r.mu.Unlock()

			if onApply != nil {
				onApply(snapshot)
			}
			if applyErr != nil {
				return applyErr
			}
			return c.SubResource(subResourceName).Apply(ctx, obj, opts...)
		},
	}
}
