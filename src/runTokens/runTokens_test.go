package runTokens

import (
	"context"
	"slices"
	"testing"

	api "renovate-operator/api/v1alpha1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// recorder is one platform's Minter; it notes each call.
type recorder struct {
	Minter
	name  string
	calls *[]string
}

func (r recorder) PrepareExecutor(context.Context, *api.RenovateJob, string) (Prepared, error) {
	*r.calls = append(*r.calls, r.name+" executor")
	return Prepared{}, nil
}
func (r recorder) PrepareDiscovery(context.Context, *api.RenovateJob) (Prepared, error) {
	*r.calls = append(*r.calls, r.name+" discovery")
	return Prepared{}, nil
}
func (r recorder) RevokeExecutor(context.Context, *api.RenovateJob, string, int64) error {
	*r.calls = append(*r.calls, r.name+" revoke executor")
	return nil
}
func (r recorder) RevokeDiscovery(context.Context, *api.RenovateJob, int64) error {
	*r.calls = append(*r.calls, r.name+" revoke discovery")
	return nil
}

// Fails if a job's tokens are created or revoked by another platform's minter,
// or if a job waits for credentials its platform does not check, or does not
// wait for those it does.
func TestByPlatform(t *testing.T) {
	ctx := context.Background()
	ready := []metav1.Condition{{Type: "CredentialsReady", Status: metav1.ConditionTrue}}
	for name, tc := range map[string]struct {
		tokens         api.RunTokens
		conditions     []metav1.Condition
		enabled, ready bool
		calls          []string
	}{
		"gitlab":            {api.RunTokens{Gitlab: &api.GitlabRunTokens{}}, ready, true, true, []string{"gitlab executor", "gitlab discovery", "gitlab revoke executor", "gitlab revoke discovery"}},
		"gitlab, not ready": {api.RunTokens{Gitlab: &api.GitlabRunTokens{}}, nil, true, false, []string{"gitlab executor", "gitlab discovery", "gitlab revoke executor", "gitlab revoke discovery"}},
		"github":            {api.RunTokens{Github: &api.GithubRunTokens{}}, nil, true, true, []string{"github executor", "github discovery", "github revoke executor", "github revoke discovery"}},
		"neither":           {api.RunTokens{}, nil, false, true, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var calls []string
			b := ByPlatform{Gitlab: recorder{name: "gitlab", calls: &calls}, Github: recorder{name: "github", calls: &calls}}
			job := &api.RenovateJob{Spec: api.RenovateJobSpec{RunTokens: tc.tokens}, Status: api.RenovateJobStatus{Conditions: tc.conditions}}
			if Enabled(job) != tc.enabled || Ready(job) != tc.ready {
				t.Errorf("enabled %t, ready %t, want %t and %t", Enabled(job), Ready(job), tc.enabled, tc.ready)
			}
			_, e1 := b.PrepareExecutor(ctx, job, "me/app")
			_, e2 := b.PrepareDiscovery(ctx, job)
			e3, e4 := b.RevokeExecutor(ctx, job, "me/app", 1), b.RevokeDiscovery(ctx, job, 1)
			for _, err := range []error{e1, e2, e3, e4} {
				if (err != nil) != !tc.enabled {
					t.Errorf("got error %v with run tokens enabled: %t", err, tc.enabled)
				}
			}
			if !slices.Equal(calls, tc.calls) {
				t.Errorf("calls %v, want %v", calls, tc.calls)
			}
		})
	}
}
