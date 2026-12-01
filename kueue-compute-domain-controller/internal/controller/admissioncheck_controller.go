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
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metaac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueac "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

const (
	conditionReasonActive                  = "Active"
	conditionMessageActive                 = "The admission check is active"
	conditionReasonParametersNotSupported  = "ParametersNotSupported"
	conditionMessageParametersNotSupported = "AdmissionCheck parameters are not supported"
)

// AdmissionCheckReconciler reconciles the Active condition on AdmissionCheck objects
// owned by this controller.
type AdmissionCheckReconciler struct {
	client client.Client
}

var _ reconcile.Reconciler = (*AdmissionCheckReconciler)(nil)

// NewAdmissionCheckReconciler returns a new AdmissionCheckReconciler.
func NewAdmissionCheckReconciler(c client.Client) *AdmissionCheckReconciler {
	return &AdmissionCheckReconciler{
		client: c,
	}
}

// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=admissionchecks,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=admissionchecks/status,verbs=patch

// Reconcile sets the Active condition on AdmissionCheck objects targeting this controller.
func (r *AdmissionCheckReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ac := &kueue.AdmissionCheck{}
	if err := r.client.Get(ctx, req.NamespacedName, ac); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if ac.Spec.ControllerName != constants.ControllerName || !ac.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	log := ctrl.LoggerFrom(ctx)
	log.V(3).Info("Reconciling AdmissionCheck")

	newCondition := metav1.Condition{
		Type:               kueue.AdmissionCheckActive,
		Status:             metav1.ConditionTrue,
		Reason:             conditionReasonActive,
		Message:            conditionMessageActive,
		ObservedGeneration: ac.Generation,
	}
	if ac.Spec.Parameters != nil {
		newCondition.Status = metav1.ConditionFalse
		newCondition.Reason = conditionReasonParametersNotSupported
		newCondition.Message = conditionMessageParametersNotSupported
	}

	currentCondition := apimeta.FindStatusCondition(ac.Status.Conditions, kueue.AdmissionCheckActive)
	if currentCondition != nil &&
		currentCondition.Status == newCondition.Status &&
		currentCondition.Reason == newCondition.Reason &&
		currentCondition.Message == newCondition.Message &&
		currentCondition.ObservedGeneration == newCondition.ObservedGeneration {
		return ctrl.Result{}, nil
	}

	if currentCondition != nil && currentCondition.Status == newCondition.Status {
		newCondition.LastTransitionTime = currentCondition.LastTransitionTime
	} else {
		newCondition.LastTransitionTime = metav1.Now()
	}

	acApply := kueueac.AdmissionCheck(ac.Name).
		WithStatus(kueueac.AdmissionCheckStatus().
			WithConditions(
				metaac.Condition().
					WithType(newCondition.Type).
					WithStatus(newCondition.Status).
					WithObservedGeneration(newCondition.ObservedGeneration).
					WithLastTransitionTime(newCondition.LastTransitionTime).
					WithReason(newCondition.Reason).
					WithMessage(newCondition.Message),
			))

	if err := r.client.Status().Apply(
		ctx,
		acApply,
		client.FieldOwner(constants.ControllerName),
		client.ForceOwnership,
	); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("applying AdmissionCheck status: %w", err)
	}

	log.V(2).Info("Updated AdmissionCheck Active condition", "status", newCondition.Status, "reason", newCondition.Reason)
	return ctrl.Result{}, nil
}

// SetupWithManager registers the AdmissionCheckReconciler with the Manager.
func (r *AdmissionCheckReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("admissioncheck").
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&kueue.AdmissionCheck{},
			&handler.TypedEnqueueRequestForObject[*kueue.AdmissionCheck]{},
			admissionCheckPredicate(),
		)).
		Complete(r)
}

func admissionCheckPredicate() predicate.TypedPredicate[*kueue.AdmissionCheck] {
	return predicate.TypedFuncs[*kueue.AdmissionCheck]{
		CreateFunc: func(e event.TypedCreateEvent[*kueue.AdmissionCheck]) bool {
			return e.Object.Spec.ControllerName == constants.ControllerName &&
				e.Object.DeletionTimestamp.IsZero()
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*kueue.AdmissionCheck]) bool {
			return e.ObjectNew.Spec.ControllerName == constants.ControllerName &&
				e.ObjectNew.DeletionTimestamp.IsZero()
		},
		DeleteFunc: func(event.TypedDeleteEvent[*kueue.AdmissionCheck]) bool {
			return false
		},
		GenericFunc: func(event.TypedGenericEvent[*kueue.AdmissionCheck]) bool {
			return false
		},
	}
}
