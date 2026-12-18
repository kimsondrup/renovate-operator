package policy

import (
	"strings"
	"testing"

	api "renovate-operator/api/v1alpha1"

	corev1 "k8s.io/api/core/v1"
)

func gitlabSpec() api.RenovateJobSpec {
	return api.RenovateJobSpec{
		Provider:  &api.RenovateProvider{Name: "gitlab"},
		RunTokens: api.RunTokens{Gitlab: &api.GitlabRunTokens{SecretName: "minter", TokenSecretKey: "token"}},
	}
}

func mintingRef() corev1.LocalObjectReference { return corev1.LocalObjectReference{Name: "minter"} }

// Each case fails if its check is removed, or if the spec is refused for
// another reason: the message names the field and why.
func TestValidateSpecConsistencyGitlabRunTokens(t *testing.T) {
	if err := ValidateSpecConsistency(gitlabSpec()); err != nil {
		t.Fatalf("a plain spec is refused: %v", err)
	}
	cases := map[string]struct {
		mutate func(*api.RenovateJobSpec)
		want   string
	}{
		"github provider": {func(s *api.RenovateJobSpec) { s.Provider.Name = "github" },
			"spec.runTokens.gitlab requires spec.provider.name gitlab"},
		"extraEnv RENOVATE_TOKEN": {func(s *api.RenovateJobSpec) {
			s.ExtraEnv = []corev1.EnvVar{{Name: "RENOVATE_TOKEN", Value: "x"}}
		}, "spec.extraEnv must not set RENOVATE_TOKEN"},
		"secretRef is the minting Secret": {func(s *api.RenovateJobSpec) { s.SecretRef = "minter" },
			"spec.secretRef must not reference the minting token Secret minter"},
		"extraEnvFrom mounts it": {func(s *api.RenovateJobSpec) {
			s.ExtraEnvFrom = []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: mintingRef()}}}
		}, "spec.extraEnvFrom must not reference the minting token Secret minter"},
		"extraEnv reads it": {func(s *api.RenovateJobSpec) {
			s.ExtraEnv = []corev1.EnvVar{{Name: "X", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: mintingRef(), Key: "token"}}}}
		}, "spec.extraEnv must not reference the minting token Secret minter"},
		"secret volume": {func(s *api.RenovateJobSpec) {
			s.ExtraVolumes = []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "minter"}}}}
		}, "spec.extraVolumes must not reference the minting token Secret minter"},
		"projected volume": {func(s *api.RenovateJobSpec) {
			s.ExtraVolumes = []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{{Secret: &corev1.SecretProjection{LocalObjectReference: mintingRef()}}}}}}}
		}, "spec.extraVolumes must not reference the minting token Secret minter"},
		"init container env reads it": {func(s *api.RenovateJobSpec) {
			s.InitContainers = []corev1.Container{{Name: "harmless"}, {Name: "seed", Env: []corev1.EnvVar{{Name: "X", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: mintingRef(), Key: "token"}}}}}}
		}, "spec.initContainers[1] must not reference the minting token Secret minter"},
		"init container envFrom mounts it": {func(s *api.RenovateJobSpec) {
			s.InitContainers = []corev1.Container{{Name: "harmless"}, {Name: "seed", EnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: mintingRef()}}}}}
		}, "spec.initContainers[1] must not reference the minting token Secret minter"},
		"webhook sync without its own token": {func(s *api.RenovateJobSpec) {
			s.Webhook = &api.RenovateWebhook{Enabled: true, Sync: &api.RenovateWebhookSync{Enabled: true}}
		}, "spec.webhook.sync.secretRef must be set"},
		"token management permission": {func(s *api.RenovateJobSpec) {
			s.RunTokens.Gitlab.RenovatedProject = &api.GitlabRenovatedProject{AdditionalPermissions: []string{"create_personal_access_token"}}
		}, "create_personal_access_token manages credentials, secrets or membership"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			spec := gitlabSpec()
			c.mutate(&spec)
			err := ValidateSpecConsistency(spec)
			if err == nil || ReasonFor(err) != ReasonInvalidSpec || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v (reason %q), want %s containing %q", err, ReasonFor(err), ReasonInvalidSpec, c.want)
			}
		})
	}
}
