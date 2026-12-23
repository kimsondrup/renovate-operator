package policy

import (
	"strings"
	"testing"

	api "renovate-operator/api/v1alpha1"

	corev1 "k8s.io/api/core/v1"
)

// Each case fails if its check is removed, or if the spec is refused for
// another reason: the message names the field and why.
func TestValidateSpecConsistencyGithubRunTokens(t *testing.T) {
	spec := func() api.RenovateJobSpec {
		return api.RenovateJobSpec{
			Provider:           &api.RenovateProvider{Name: "github"},
			GithubAppReference: &api.GithubAppReference{SecretName: "app"},
			RunTokens:          api.RunTokens{Github: &api.GithubRunTokens{}},
		}
	}
	if err := ValidateSpecConsistency(spec()); err != nil {
		t.Fatalf("a plain spec is refused: %v", err)
	}
	for name, tc := range map[string]struct {
		mutate func(*api.RenovateJobSpec)
		want   string
	}{
		"another platform": {func(s *api.RenovateJobSpec) { s.Provider.Name, s.GithubAppReference = "gitlab", nil },
			"spec.runTokens.github requires spec.provider.name github"},
		"no App": {func(s *api.RenovateJobSpec) { s.GithubAppReference = nil },
			"spec.runTokens.github requires spec.githubAppReference"},
		"an installation set's hostRules": {func(s *api.RenovateJobSpec) { s.GithubAppReference.HostRulesSecretName = "shared" },
			"spec.runTokens.github cannot be combined with the hostRules of a GitHubAppInstallationSet"},
		"its own token": {func(s *api.RenovateJobSpec) { s.ExtraEnv = []corev1.EnvVar{{Name: "RENOVATE_TOKEN", Value: "x"}} },
			"spec.extraEnv must not set RENOVATE_TOKEN"},
		"its own additional config": {func(s *api.RenovateJobSpec) {
			s.ExtraEnv = []corev1.EnvVar{{Name: "RENOVATE_ADDITIONAL_CONFIG_FILE", Value: "/x.json"}}
		}, "spec.extraEnv must not set RENOVATE_ADDITIONAL_CONFIG_FILE"},
		"the App's Secret in the pod": {func(s *api.RenovateJobSpec) { s.SecretRef = "app" },
			"spec.secretRef must not reference the GitHub App's Secret app"},
		"the App's Secret in an init container": {func(s *api.RenovateJobSpec) {
			s.InitContainers = []corev1.Container{{EnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app"}}}}}}
		}, "spec.initContainers[0] must not reference the GitHub App's Secret app"},
	} {
		t.Run(name, func(t *testing.T) {
			s := spec()
			tc.mutate(&s)
			if err := ValidateSpecConsistency(s); err == nil || !strings.HasPrefix(err.Error(), tc.want) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
		})
	}
}
