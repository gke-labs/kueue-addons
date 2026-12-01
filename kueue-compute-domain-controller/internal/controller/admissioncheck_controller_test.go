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

package controller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueac "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

func TestAdmissionCheckReconciler(t *testing.T) {
	const testACName = "compute-domain"
	earlierTime := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	errApplyFailed := errors.New("status apply failed")

	baseAC := utiltesting.MakeAdmissionCheck(testACName).
		ControllerName(constants.ControllerName).
		Generation(1)

	activeCondGen1 := metav1.Condition{
		Type:               kueue.AdmissionCheckActive,
		Status:             metav1.ConditionTrue,
		Reason:             conditionReasonActive,
		Message:            conditionMessageActive,
		ObservedGeneration: 1,
		LastTransitionTime: earlierTime,
	}
	inactiveCondGen1 := metav1.Condition{
		Type:               kueue.AdmissionCheckActive,
		Status:             metav1.ConditionFalse,
		Reason:             conditionReasonParametersNotSupported,
		Message:            conditionMessageParametersNotSupported,
		ObservedGeneration: 1,
		LastTransitionTime: earlierTime,
	}

	testCases := map[string]struct {
		admissionCheck              *kueue.AdmissionCheck
		requestName                 string
		applyErr                    error
		wantConditions              []metav1.Condition
		wantApplyCount              int
		wantErr                     error
		wantPreservedTransitionTime bool
	}{
		"not found returns without error or writes": {
			requestName:    "missing-ac",
			wantApplyCount: 0,
		},
		"unrelated controller is ignored without writes": {
			admissionCheck: utiltesting.MakeAdmissionCheck("other-ac").
				ControllerName("example.io/other-controller").
				Generation(1).
				Obj(),
			requestName:    "other-ac",
			wantApplyCount: 0,
		},
		"deleting admission check is ignored without writes": {
			admissionCheck: baseAC.Clone().
				Finalizers("kueue.x-k8s.io/resource-in-use").
				DeletionTimestamp(earlierTime.Time).
				Obj(),
			requestName:    testACName,
			wantApplyCount: 0,
		},
		"managed check without parameters becomes Active=True": {
			admissionCheck: baseAC.Clone().Obj(),
			requestName:    testACName,
			wantConditions: []metav1.Condition{
				{
					Type:               kueue.AdmissionCheckActive,
					Status:             metav1.ConditionTrue,
					Reason:             conditionReasonActive,
					Message:            conditionMessageActive,
					ObservedGeneration: 1,
				},
			},
			wantApplyCount: 1,
		},
		"managed check with parameters becomes Active=False": {
			admissionCheck: baseAC.Clone().
				Parameters("example.io", "Config", "custom").
				Obj(),
			requestName: testACName,
			wantConditions: []metav1.Condition{
				{
					Type:               kueue.AdmissionCheckActive,
					Status:             metav1.ConditionFalse,
					Reason:             conditionReasonParametersNotSupported,
					Message:            conditionMessageParametersNotSupported,
					ObservedGeneration: 1,
				},
			},
			wantApplyCount: 1,
		},
		"already Active=True at same generation performs zero writes": {
			admissionCheck: baseAC.Clone().
				Condition(activeCondGen1).
				Obj(),
			requestName:                 testACName,
			wantConditions:              []metav1.Condition{activeCondGen1},
			wantApplyCount:              0,
			wantPreservedTransitionTime: true,
		},
		"already Active=False at same generation performs zero writes": {
			admissionCheck: baseAC.Clone().
				Parameters("example.io", "Config", "custom").
				Condition(inactiveCondGen1).
				Obj(),
			requestName:                 testACName,
			wantConditions:              []metav1.Condition{inactiveCondGen1},
			wantApplyCount:              0,
			wantPreservedTransitionTime: true,
		},
		"adding parameters transitions Active from True to False": {
			admissionCheck: baseAC.Clone().
				Generation(2).
				Parameters("example.io", "Config", "custom").
				Condition(activeCondGen1).
				Obj(),
			requestName: testACName,
			wantConditions: []metav1.Condition{
				{
					Type:               kueue.AdmissionCheckActive,
					Status:             metav1.ConditionFalse,
					Reason:             conditionReasonParametersNotSupported,
					Message:            conditionMessageParametersNotSupported,
					ObservedGeneration: 2,
				},
			},
			wantApplyCount: 1,
		},
		"removing parameters transitions Active from False to True": {
			admissionCheck: baseAC.Clone().
				Generation(2).
				Condition(inactiveCondGen1).
				Obj(),
			requestName: testACName,
			wantConditions: []metav1.Condition{
				{
					Type:               kueue.AdmissionCheckActive,
					Status:             metav1.ConditionTrue,
					Reason:             conditionReasonActive,
					Message:            conditionMessageActive,
					ObservedGeneration: 2,
				},
			},
			wantApplyCount: 1,
		},
		"generation bump updates ObservedGeneration and preserves LastTransitionTime": {
			admissionCheck: baseAC.Clone().
				Generation(2).
				Condition(activeCondGen1).
				Obj(),
			requestName: testACName,
			wantConditions: []metav1.Condition{
				{
					Type:               kueue.AdmissionCheckActive,
					Status:             metav1.ConditionTrue,
					Reason:             conditionReasonActive,
					Message:            conditionMessageActive,
					ObservedGeneration: 2,
					LastTransitionTime: earlierTime,
				},
			},
			wantApplyCount:              1,
			wantPreservedTransitionTime: true,
		},
		"stale reason is rewritten and LastTransitionTime is preserved": {
			admissionCheck: baseAC.Clone().
				Condition(metav1.Condition{
					Type:               kueue.AdmissionCheckActive,
					Status:             metav1.ConditionTrue,
					Reason:             "StaleReason",
					Message:            conditionMessageActive,
					ObservedGeneration: 1,
					LastTransitionTime: earlierTime,
				}).
				Obj(),
			requestName:                 testACName,
			wantConditions:              []metav1.Condition{activeCondGen1},
			wantApplyCount:              1,
			wantPreservedTransitionTime: true,
		},
		"stale message is rewritten and LastTransitionTime is preserved": {
			admissionCheck: baseAC.Clone().
				Condition(metav1.Condition{
					Type:               kueue.AdmissionCheckActive,
					Status:             metav1.ConditionTrue,
					Reason:             conditionReasonActive,
					Message:            "Stale message",
					ObservedGeneration: 1,
					LastTransitionTime: earlierTime,
				}).
				Obj(),
			requestName:                 testACName,
			wantConditions:              []metav1.Condition{activeCondGen1},
			wantApplyCount:              1,
			wantPreservedTransitionTime: true,
		},
		"status that contradicts the spec is corrected": {
			admissionCheck: baseAC.Clone().
				Condition(metav1.Condition{
					Type:               kueue.AdmissionCheckActive,
					Status:             metav1.ConditionFalse,
					Reason:             conditionReasonActive,
					Message:            conditionMessageActive,
					ObservedGeneration: 1,
					LastTransitionTime: earlierTime,
				}).
				Obj(),
			requestName: testACName,
			wantConditions: []metav1.Condition{
				{
					Type:               kueue.AdmissionCheckActive,
					Status:             metav1.ConditionTrue,
					Reason:             conditionReasonActive,
					Message:            conditionMessageActive,
					ObservedGeneration: 1,
				},
			},
			wantApplyCount: 1,
		},
		"concurrent delete during status apply is ignored": {
			admissionCheck: baseAC.Clone().Obj(),
			requestName:    testACName,
			applyErr:       apierrors.NewNotFound(schema.GroupResource{Group: kueue.SchemeGroupVersion.Group, Resource: "admissionchecks"}, testACName),
			wantApplyCount: 1,
		},
		"transient status apply error is returned": {
			admissionCheck: baseAC.Clone().Obj(),
			requestName:    testACName,
			applyErr:       errApplyFailed,
			wantApplyCount: 1,
			wantErr:        errApplyFailed,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := kueue.AddToScheme(scheme); err != nil {
				t.Fatalf("failed to add kueue scheme: %v", err)
			}

			var (
				applyCount          int
				gotFieldOwner       string
				gotForce            bool
				gotAppliedCondCount int
				gotAppliedHasSpec   bool
				unexpectedCall      string
			)

			builder := fake.NewClientBuilder().
				WithScheme(scheme).
				WithStatusSubresource(&kueue.AdmissionCheck{}).
				WithInterceptorFuncs(interceptor.Funcs{
					SubResourceApply: func(
						ctx context.Context,
						c client.Client,
						subResourceName string,
						obj runtime.ApplyConfiguration,
						opts ...client.SubResourceApplyOption,
					) error {
						applyCount++
						applyOpts := (&client.SubResourceApplyOptions{}).ApplyOpts(opts)
						gotFieldOwner = applyOpts.FieldManager
						gotForce = applyOpts.Force != nil && *applyOpts.Force
						if acCfg, ok := obj.(*kueueac.AdmissionCheckApplyConfiguration); ok {
							gotAppliedHasSpec = acCfg.Spec != nil
							if acCfg.Status != nil {
								gotAppliedCondCount = len(acCfg.Status.Conditions)
							}
						}
						if tc.applyErr != nil {
							return tc.applyErr
						}
						return c.SubResource(subResourceName).Apply(ctx, obj, opts...)
					},
					SubResourceUpdate: func(
						_ context.Context,
						_ client.Client,
						_ string,
						_ client.Object,
						_ ...client.SubResourceUpdateOption,
					) error {
						unexpectedCall = "SubResourceUpdate"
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
						unexpectedCall = "SubResourcePatch"
						return errors.New("unexpected SubResourcePatch call")
					},
				})

			if tc.admissionCheck != nil {
				builder = builder.WithObjects(tc.admissionCheck)
			}

			fakeClient := builder.Build()
			reconciler := NewAdmissionCheckReconciler(fakeClient)

			gotResult, gotErr := reconciler.Reconcile(t.Context(), ctrl.Request{
				Name: tc.requestName,
			})

			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected Reconcile() error (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(ctrl.Result{}, gotResult); diff != "" {
				t.Errorf("unexpected Reconcile() result (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff("", unexpectedCall); diff != "" {
				t.Errorf("unexpected write verb (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantApplyCount, applyCount); diff != "" {
				t.Errorf("unexpected status apply count (-want,+got):\n%s", diff)
			}

			if tc.wantApplyCount > 0 {
				if diff := cmp.Diff(constants.ControllerName, gotFieldOwner); diff != "" {
					t.Errorf("unexpected SSA field manager (-want,+got):\n%s", diff)
				}
				if !gotForce {
					t.Errorf("expected ForceOwnership to be set on SSA status apply")
				}
				if diff := cmp.Diff(1, gotAppliedCondCount); diff != "" {
					t.Errorf("expected SSA payload to contain only the Active condition (-want,+got):\n%s", diff)
				}
				if gotAppliedHasSpec {
					t.Errorf("expected SSA status apply payload to omit spec")
				}
			}

			if tc.admissionCheck == nil || tc.applyErr != nil {
				return
			}

			gotAC := &kueue.AdmissionCheck{}
			if err := fakeClient.Get(t.Context(), types.NamespacedName{Name: tc.requestName}, gotAC); err != nil {
				t.Fatalf("failed to fetch AdmissionCheck: %v", err)
			}

			condCmpOpts := []cmp.Option{
				cmpopts.SortSlices(func(a, b metav1.Condition) bool {
					return a.Type < b.Type
				}),
			}
			if !tc.wantPreservedTransitionTime {
				condCmpOpts = append(condCmpOpts, cmpopts.IgnoreFields(metav1.Condition{}, "LastTransitionTime"))
			}

			if diff := cmp.Diff(tc.wantConditions, gotAC.Status.Conditions, condCmpOpts...); diff != "" {
				t.Errorf("unexpected AdmissionCheck status conditions (-want,+got):\n%s", diff)
			}

			if tc.wantApplyCount > 0 && !tc.wantPreservedTransitionTime {
				idx := slices.IndexFunc(gotAC.Status.Conditions, func(c metav1.Condition) bool {
					return c.Type == kueue.AdmissionCheckActive
				})
				if idx < 0 {
					t.Fatalf("expected Active condition to be present")
				}
				if gotAC.Status.Conditions[idx].LastTransitionTime.IsZero() {
					t.Errorf("expected Active condition LastTransitionTime to be non-zero")
				}
				if gotAC.Status.Conditions[idx].LastTransitionTime.Equal(&earlierTime) {
					t.Errorf("expected Active condition LastTransitionTime to be updated on status transition")
				}
			}
		})
	}
}

type predicateEventKind int

const (
	predicateEventCreate predicateEventKind = iota
	predicateEventUpdate
	predicateEventDelete
	predicateEventGeneric
)

func TestAdmissionCheckPredicate(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	managed := utiltesting.MakeAdmissionCheck("managed").
		ControllerName(constants.ControllerName).
		Obj()
	unmanaged := utiltesting.MakeAdmissionCheck("unmanaged").
		ControllerName("example.io/other").
		Obj()
	deleting := utiltesting.MakeAdmissionCheck("deleting").
		ControllerName(constants.ControllerName).
		Finalizers("kueue.x-k8s.io/resource-in-use").
		DeletionTimestamp(now).
		Obj()

	pred := admissionCheckPredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		obj       *kueue.AdmissionCheck
		want      bool
	}{
		"create managed": {
			eventKind: predicateEventCreate,
			obj:       managed,
			want:      true,
		},
		"create unmanaged": {
			eventKind: predicateEventCreate,
			obj:       unmanaged,
			want:      false,
		},
		"create deleting": {
			eventKind: predicateEventCreate,
			obj:       deleting,
			want:      false,
		},
		"update managed": {
			eventKind: predicateEventUpdate,
			obj:       managed,
			want:      true,
		},
		"update unmanaged": {
			eventKind: predicateEventUpdate,
			obj:       unmanaged,
			want:      false,
		},
		"update deleting": {
			eventKind: predicateEventUpdate,
			obj:       deleting,
			want:      false,
		},
		"delete managed": {
			eventKind: predicateEventDelete,
			obj:       managed,
			want:      false,
		},
		"generic managed": {
			eventKind: predicateEventGeneric,
			obj:       managed,
			want:      false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var got bool
			switch tc.eventKind {
			case predicateEventCreate:
				got = pred.Create(event.TypedCreateEvent[*kueue.AdmissionCheck]{Object: tc.obj})
			case predicateEventUpdate:
				got = pred.Update(event.TypedUpdateEvent[*kueue.AdmissionCheck]{ObjectNew: tc.obj})
			case predicateEventDelete:
				got = pred.Delete(event.TypedDeleteEvent[*kueue.AdmissionCheck]{Object: tc.obj})
			case predicateEventGeneric:
				got = pred.Generic(event.TypedGenericEvent[*kueue.AdmissionCheck]{Object: tc.obj})
			default:
				t.Fatalf("unknown eventKind %d", tc.eventKind)
			}
			if got != tc.want {
				t.Errorf("predicate event %d = %v, want %v", tc.eventKind, got, tc.want)
			}
		})
	}
}
