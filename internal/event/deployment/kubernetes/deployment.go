package kubernetes

import (
	"maps"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"

	"cargowatch/internal/event/deployment"
	"cargowatch/internal/secret"
)

// Compare describes the net environment change between two observed generations.
func Compare(previous, current *appsv1.Deployment, observedAt time.Time) (deployment.Transition, bool) {
	if previous == nil || current == nil || current.UID == "" || previous.UID != current.UID ||
		previous.Namespace != current.Namespace || previous.Name != current.Name ||
		previous.Generation <= 0 || previous.Generation >= current.Generation {
		return deployment.Transition{}, false
	}

	before, after := previous.Spec.Template.Spec, current.Spec.Template.Spec
	changes := compareContainers(before.Containers, after.Containers, false)
	changes = append(changes, compareContainers(before.InitContainers, after.InitContainers, true)...)
	if len(changes) == 0 {
		return deployment.Transition{}, false
	}

	return deployment.Transition{
		Namespace:          current.Namespace,
		Deployment:         current.Name,
		DeploymentUID:      string(current.UID),
		CreatedAt:          current.CreationTimestamp.Time,
		ObservedAt:         observedAt,
		PreviousGeneration: previous.Generation,
		Generation:         current.Generation,
		Changes:            changes,
	}, true
}

func compareContainers(before, after []corev1.Container, init bool) []deployment.Change {
	oldContainers := containersByName(before)
	newContainers := containersByName(after)
	var changes []deployment.Change
	for _, name := range sortedNames(oldContainers, newContainers) {
		oldContainer, newContainer := oldContainers[name], newContainers[name]
		oldEnv, newEnv := variablesByName(oldContainer.Env), variablesByName(newContainer.Env)
		for _, variable := range sortedNames(oldEnv, newEnv) {
			oldValues, newValues := oldEnv[variable], newEnv[variable]
			if slices.EqualFunc(oldValues, newValues, func(old, current envValue) bool {
				return old.literal.Reveal() == current.literal.Reveal() && equality.Semantic.DeepEqual(old.source, current.source)
			}) {
				continue
			}
			changes = append(changes, deployment.Change{
				Container: name,
				Init:      init,
				Field:     deployment.Env,
				Variable:  variable,
				Kind:      changeKind(len(oldValues), len(newValues)),
				Before:    envReferences(oldValues),
				After:     envReferences(newValues),
			})
		}

		oldSources, newSources := envFromReferences(oldContainer.EnvFrom), envFromReferences(newContainer.EnvFrom)
		if !slices.Equal(oldSources, newSources) {
			changes = append(changes, deployment.Change{
				Container: name,
				Init:      init,
				Field:     deployment.EnvFrom,
				Kind:      changeKind(len(oldSources), len(newSources)),
				Before:    oldSources,
				After:     newSources,
			})
		}
	}
	return changes
}

func changeKind(before, after int) deployment.ChangeKind {
	switch {
	case before == 0:
		return deployment.Added
	case after == 0:
		return deployment.Removed
	default:
		return deployment.Modified
	}
}

func containersByName(containers []corev1.Container) map[string]corev1.Container {
	result := make(map[string]corev1.Container, len(containers))
	for _, container := range containers {
		result[container.Name] = container
	}
	return result
}

type envValue struct {
	literal secret.Secret
	source  *corev1.EnvVarSource
}

func variablesByName(variables []corev1.EnvVar) map[string][]envValue {
	result := make(map[string][]envValue, len(variables))
	for _, variable := range variables {
		result[variable.Name] = append(result[variable.Name], envValue{literal: secret.New(variable.Value), source: variable.ValueFrom})
	}
	return result
}

func sortedNames[V any](before, after map[string]V) []string {
	names := slices.Collect(maps.Keys(before))
	for name := range after {
		if _, exists := before[name]; !exists {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

func envReferences(values []envValue) []deployment.Reference {
	var references []deployment.Reference
	for _, value := range values {
		source := value.source
		if source == nil {
			continue
		}
		switch {
		case source.ConfigMapKeyRef != nil:
			ref := source.ConfigMapKeyRef
			references = append(references, deployment.Reference{
				Kind:     deployment.ConfigMap,
				Name:     ref.Name,
				Key:      ref.Key,
				Optional: ref.Optional != nil && *ref.Optional,
			})
		case source.SecretKeyRef != nil:
			ref := source.SecretKeyRef
			references = append(references, deployment.Reference{
				Kind:     deployment.Secret,
				Name:     ref.Name,
				Key:      ref.Key,
				Optional: ref.Optional != nil && *ref.Optional,
			})
		}
	}
	return references
}

func envFromReferences(sources []corev1.EnvFromSource) []deployment.Reference {
	var references []deployment.Reference
	for _, source := range sources {
		switch {
		case source.ConfigMapRef != nil:
			ref := source.ConfigMapRef
			references = append(references, deployment.Reference{
				Kind:     deployment.ConfigMap,
				Name:     ref.Name,
				Prefix:   source.Prefix,
				Optional: ref.Optional != nil && *ref.Optional,
			})
		case source.SecretRef != nil:
			ref := source.SecretRef
			references = append(references, deployment.Reference{
				Kind:     deployment.Secret,
				Name:     ref.Name,
				Prefix:   source.Prefix,
				Optional: ref.Optional != nil && *ref.Optional,
			})
		}
	}
	return references
}
