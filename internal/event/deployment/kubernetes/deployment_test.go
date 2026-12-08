package kubernetes

import (
	"slices"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"cargowatch/internal/event/deployment"
)

func TestCompareDeploymentEnvironment(t *testing.T) {
	at := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	before := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "web",
			Namespace:         "test",
			UID:               "web-before",
			Generation:        1,
			CreationTimestamp: metav1.NewTime(at),
		},
	}
	before.Spec.Template.Spec.InitContainers = []corev1.Container{{
		Name: "init",
		Env:  []corev1.EnvVar{{Name: "TOKEN", Value: "old-literal"}},
	}}

	after := before.DeepCopy()
	after.Generation = 3
	after.Spec.Template.Spec.InitContainers[0].Env = []corev1.EnvVar{
		{
			Name: "TOKEN",
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "credentials"},
				Key:                  "token",
			}},
		},
		{Name: "MODE", Value: "new-literal"},
	}
	changes, ok := Compare(before, after, at.Add(time.Minute))
	if !ok || changes.PreviousGeneration != 1 || changes.Generation != 3 || len(changes.Changes) != 2 {
		t.Fatalf("transition = %+v", changes)
	}
	added, modified := changes.Changes[0], changes.Changes[1]
	if !added.Init || added.Container != "init" || added.Field != deployment.Env ||
		added.Variable != "MODE" || added.Kind != deployment.Added || len(added.After) != 0 {
		t.Fatalf("added variable = %+v", added)
	}
	if !modified.Init || modified.Variable != "TOKEN" || modified.Kind != deployment.Modified ||
		len(modified.Before) != 0 || !slices.Equal(modified.After, []deployment.Reference{{
		Kind: deployment.Secret,
		Name: "credentials",
		Key:  "token",
	}}) {
		t.Fatalf("modified variable = %+v", modified)
	}

	recreated := after.DeepCopy()
	recreated.UID = "web-recreated"
	if _, ok := Compare(before, recreated, at); ok {
		t.Fatal("compared two different Deployments")
	}
	unrelated := before.DeepCopy()
	unrelated.Generation++
	unrelated.Spec.Replicas = new(int32(3))
	if _, ok := Compare(before, unrelated, at); ok {
		t.Fatal("reported a replica change as an environment change")
	}
	if _, ok := Compare(after, before, at); ok {
		t.Fatal("reported a backwards generation transition")
	}
}
