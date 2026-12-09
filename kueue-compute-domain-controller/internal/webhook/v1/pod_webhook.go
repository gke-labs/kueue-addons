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

package v1

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

var (
	computeDomainLabelPath   = field.NewPath("metadata", "labels").Key(constants.PodComputeDomainLabel)
	containersAnnotationPath = field.NewPath("metadata", "annotations").Key(constants.PodContainersAnnotation)
	resourceClaimsPath       = field.NewPath("spec", "resourceClaims")
)

// SetupPodWebhookWithManager registers the Pod mutating webhook with mgr.
func SetupPodWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &corev1.Pod{}).
		WithDefaulter(&podCustomDefaulter{}).
		Complete()
}

// +kubebuilder:webhook:path=/mutate--v1-pod,mutating=true,failurePolicy=fail,reinvocationPolicy=Never,sideEffects=None,groups="",resources=pods,verbs=create,versions=v1,name=mpod.compute-domain.kueue-addons.gke.io,admissionReviewVersions=v1,patch=`{"objectSelector":{"matchExpressions":[{"key":"compute-domain.kueue-addons.gke.io/name","operator":"Exists"}]}}`

type podCustomDefaulter struct{}

var _ admission.Defaulter[*corev1.Pod] = (*podCustomDefaulter)(nil)

// Default injects the ComputeDomain ResourceClaimTemplate and container claim references
// into Pods carrying constants.PodComputeDomainLabel.
func (d *podCustomDefaulter) Default(ctx context.Context, pod *corev1.Pod) error {
	templateName, hasLabel := pod.Labels[constants.PodComputeDomainLabel]
	if !hasLabel {
		return nil
	}

	log := ctrl.LoggerFrom(ctx)

	var allErrs field.ErrorList

	templateNameValid := true
	if err := validateTemplateName(templateName); err != nil {
		allErrs = append(allErrs, err)
		templateNameValid = false
	}

	var targetContainers sets.Set[string]
	containersRaw, hasAnnotation := pod.Annotations[constants.PodContainersAnnotation]
	if !hasAnnotation {
		allErrs = append(allErrs, field.Required(
			containersAnnotationPath,
			fmt.Sprintf("required when label %q is set", constants.PodComputeDomainLabel),
		))
	} else if containerNames, err := constants.ParseContainersAnnotation(containersRaw); err != nil {
		allErrs = append(allErrs, field.Invalid(containersAnnotationPath, containersRaw, err.Error()))
	} else {
		podContainers := podContainerNames(&pod.Spec)
		for _, name := range containerNames {
			if !podContainers.Has(name) {
				allErrs = append(allErrs, field.Invalid(
					containersAnnotationPath,
					name,
					"container not found in pod spec.containers or spec.initContainers",
				))
			}
		}
		targetContainers = sets.New(containerNames...)
	}

	hasMatchingClaim := false
	if templateNameValid {
		for i, claim := range pod.Spec.ResourceClaims {
			if claim.Name != constants.PodResourceClaimName {
				continue
			}
			if claim.ResourceClaimName == nil &&
				claim.ResourceClaimTemplateName != nil &&
				*claim.ResourceClaimTemplateName == templateName {
				hasMatchingClaim = true
				continue
			}
			allErrs = append(allErrs, field.Invalid(
				resourceClaimsPath.Index(i).Child("name"),
				claim.Name,
				fmt.Sprintf(
					"is reserved for the ComputeDomain ResourceClaimTemplate %q that this controller injects; remove or rename this entry",
					templateName,
				),
			))
		}
	}

	if len(allErrs) > 0 {
		// A Pod created with metadata.generateName has no name yet at mutating admission.
		podName := cmp.Or(pod.Name, pod.GenerateName)
		err := apierrors.NewInvalid(corev1.SchemeGroupVersion.WithKind("Pod").GroupKind(), podName, allErrs)
		log.V(3).Info(
			"Rejected Pod ComputeDomain claim injection",
			"generateName", pod.GenerateName,
			"claimTemplate", templateName,
			"reason", allErrs.ToAggregate().Error(),
		)
		return err
	}

	if !hasMatchingClaim {
		pod.Spec.ResourceClaims = append(pod.Spec.ResourceClaims, corev1.PodResourceClaim{
			Name:                      constants.PodResourceClaimName,
			ResourceClaimTemplateName: new(templateName),
		})
	}

	addedRefs := addContainerClaimRefs(pod.Spec.InitContainers, targetContainers)
	addedRefs += addContainerClaimRefs(pod.Spec.Containers, targetContainers)

	if !hasMatchingClaim || addedRefs > 0 {
		log.V(3).Info(
			"Injected ComputeDomain ResourceClaim into Pod",
			"generateName", pod.GenerateName,
			"claimTemplate", templateName,
			"claimAdded", !hasMatchingClaim,
			"containerRefsAdded", addedRefs,
		)
	} else {
		log.V(4).Info(
			"Pod already has ComputeDomain ResourceClaim and container references",
			"claimTemplate", templateName,
		)
	}
	return nil
}

// validateTemplateName verifies that templateName is a non-empty DNS-1123 label,
// matching the naming contract for managed ComputeDomain and ResourceClaimTemplate objects.
func validateTemplateName(templateName string) *field.Error {
	if templateName == "" {
		return field.Invalid(computeDomainLabelPath, templateName, "must not be empty")
	}
	if msgs := content.IsDNS1123Label(templateName); len(msgs) > 0 {
		return field.Invalid(computeDomainLabelPath, templateName, strings.Join(msgs, "; "))
	}
	return nil
}

func podContainerNames(spec *corev1.PodSpec) sets.Set[string] {
	names := sets.New[string]()
	for i := range spec.InitContainers {
		names.Insert(spec.InitContainers[i].Name)
	}
	for i := range spec.Containers {
		names.Insert(spec.Containers[i].Name)
	}
	return names
}

// addContainerClaimRefs appends a reference to constants.PodResourceClaimName in
// Resources.Claims for each container in containers whose name is in targetContainers,
// leaving existing claims intact and skipping containers that already reference it.
// It mutates containers in place and returns the number of claim references added.
func addContainerClaimRefs(containers []corev1.Container, targetContainers sets.Set[string]) int {
	added := 0
	for i := range containers {
		c := &containers[i]
		if !targetContainers.Has(c.Name) {
			continue
		}
		if slices.ContainsFunc(c.Resources.Claims, func(rc corev1.ResourceClaim) bool {
			return rc.Name == constants.PodResourceClaimName
		}) {
			continue
		}
		c.Resources.Claims = append(c.Resources.Claims, corev1.ResourceClaim{
			Name: constants.PodResourceClaimName,
		})
		added++
	}
	return added
}
