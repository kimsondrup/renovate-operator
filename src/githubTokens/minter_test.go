package githubTokens

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/internal/policy"
	"renovate-operator/internal/utils"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// wireScope is the body of POST /app/installations/{id}/access_tokens.
type wireScope struct {
	Repositories []string          `json:"repositories"`
	Permissions  map[string]string `json:"permissions"`
}

// fakeGithub is the part of GitHub's API the minter uses, for an App installed
// on the account "me".
type fakeGithub struct {
	srv *httptest.Server
	// what each token was asked for, in order; token n is "ghs_n"
	created []wireScope
	revoked []string
	// refuse creating tokens after this many, when not negative
	failAfter int
	// answer to revoking instead of 204, when set
	revokeAnswer int
}

func newFakeGithub(t *testing.T) *fakeGithub {
	f := &fakeGithub{failAfter: -1}
	name := func(n int) string { return "ghs_" + string(rune('0'+n)) }
	mux := http.NewServeMux()
	mux.HandleFunc("POST /app/installations/77/access_tokens", func(w http.ResponseWriter, r *http.Request) {
		if f.failAfter == len(f.created) {
			http.Error(w, `{"message":"There is at least one repository that does not exist or is not accessible to the parent installation."}`, http.StatusUnprocessableEntity)
			return
		}
		var scope wireScope
		if r.ContentLength != 0 {
			dec := json.NewDecoder(r.Body)
			dec.DisallowUnknownFields()
			if err := dec.Decode(&scope); err != nil {
				t.Errorf("decoding the request: %v", err)
			}
		}
		f.created = append(f.created, scope)
		answer := map[string]any{"token": name(len(f.created)), "expires_at": time.Now().Add(time.Hour)}
		var repositories []map[string]string
		for _, repository := range scope.Repositories {
			repositories = append(repositories, map[string]string{"full_name": "me/" + repository})
		}
		if repositories != nil {
			answer["repositories"] = repositories
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(answer)
	})
	mux.HandleFunc("DELETE /installation/token", func(w http.ResponseWriter, r *http.Request) {
		if f.revokeAnswer != 0 {
			w.WriteHeader(f.revokeAnswer)
			return
		}
		f.revoked = append(f.revoked, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		w.WriteHeader(http.StatusNoContent)
	})
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

type harness struct {
	client client.Client
	github *fakeGithub
	m      *minter
	job    *api.RenovateJob
}

func newHarness(t *testing.T, read *api.GithubReadTargets, project string) *harness {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{api.AddToScheme, corev1.AddToScheme, batchv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	github := newFakeGithub(t)
	job := &api.RenovateJob{
		ObjectMeta: metav1.ObjectMeta{Name: "rj", Namespace: "ns", UID: "rj-uid"},
		Spec: api.RenovateJobSpec{
			Provider: &api.RenovateProvider{Name: "github", Endpoint: github.srv.URL},
			GithubAppReference: &api.GithubAppReference{
				SecretName: "app", AppIdSecretKey: "id", InstallationIdSecretKey: "inst", PemSecretKey: "pem",
			},
			RunTokens: api.RunTokens{Github: &api.GithubRunTokens{Read: read}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(job,
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "ns", Labels: map[string]string{api.LabelAllowRef: "true"}},
			Data: map[string][]byte{"id": []byte("1"), "inst": []byte("77"),
				"pem": pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})},
		},
		&api.RenovateProject{
			ObjectMeta: metav1.ObjectMeta{Name: utils.RenovateProjectCRDName("rj", project), Namespace: "ns", UID: "rp-uid"},
			Spec:       api.RenovateProjectSpec{Project: project},
		}).Build()
	return &harness{client: c, github: github, job: job,
		m: &minter{client: c, policy: policy.Policy{}, httpClient: github.srv.Client(), logger: logr.Discard()}}
}

func (h *harness) secrets(t *testing.T) []corev1.Secret {
	t.Helper()
	list := &corev1.SecretList{}
	if err := h.client.List(context.Background(), list, client.HasLabels{api.LabelJobType}); err != nil {
		t.Fatal(err)
	}
	return list.Items
}

// readOnly is what a token for reading other repositories is asked for.
var readOnly = map[string]string{"contents": "read", "metadata": "read"}

// rules renders the hostRules a run gets, given its own repository's rule.
func rules(endpoint, own, read string) string {
	out := `{"hostRules":[{"matchHost":"` + endpoint + `/repos/","hostType":"github","token":"` + read + `","readOnly":true}` + own
	for _, hostType := range []string{"github-tags", "github-releases", "github-release-attachments", "github-digest", "github-changelog"} {
		out += `,{"matchHost":"` + endpoint + `/","hostType":"` + hostType + `","token":"` + read + `"}`
	}
	return out + `]}`
}

// Fails if a run's token reaches more than its own repository, if its second
// token can do more than read, or reads more or less than spec.runTokens.github
// says, or if the Secret does not hold them the way the pod uses them.
func TestARunGetsTokensForItsRepository(t *testing.T) {
	own := func(endpoint string) string {
		return `,{"matchHost":"` + endpoint + `/repos/me/app/","hostType":"github","token":"ghs_1"}`
	}
	none := func(string) string { return "" }
	const empty = `{"hostRules":[]}`
	for name, tc := range map[string]struct {
		read      *api.GithubReadTargets
		discovery bool
		created   []wireScope
		own       func(endpoint string) string
		readToken string
	}{
		"reads everything": {nil, false,
			[]wireScope{{Repositories: []string{"app"}}, {Permissions: readOnly}}, own, "ghs_2"},
		"reads what is listed": {&api.GithubReadTargets{Repositories: []string{"me/presets", "me/lib"}}, false,
			[]wireScope{{Repositories: []string{"app"}}, {Repositories: []string{"presets", "lib"}, Permissions: readOnly}}, own, "ghs_2"},
		"reads nothing else": {&api.GithubReadTargets{}, false,
			[]wireScope{{Repositories: []string{"app"}}}, nil, ""},
		"discovery reads everything": {nil, true,
			[]wireScope{{Permissions: readOnly}}, nil, ""},
		"discovery reads what is listed": {&api.GithubReadTargets{Repositories: []string{"me/presets"}}, true,
			[]wireScope{{Permissions: map[string]string{"metadata": "read"}}, {Repositories: []string{"presets"}, Permissions: readOnly}}, none, "ghs_2"},
		"discovery reads nothing else": {&api.GithubReadTargets{}, true,
			[]wireScope{{Permissions: map[string]string{"metadata": "read"}}}, nil, ""},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			h := newHarness(t, tc.read, "me/app")
			prepare := func() (string, int64, error) {
				p, err := h.m.PrepareExecutor(ctx, h.job, "me/app")
				return p.SecretName, p.TokenID, err
			}
			labels := map[string]string{
				"app.kubernetes.io/managed-by": "renovate-operator", "app.kubernetes.io/component": "github-token",
				api.LabelRenovateJob: "rj", api.LabelJobType: "executor", api.LabelProject: utils.KubernetesCompatibleProjectName("me/app"),
			}
			owner := metav1.OwnerReference{APIVersion: "renovate-operator.mogenius.com/v1alpha1", Kind: "RenovateProject", Name: utils.RenovateProjectCRDName("rj", "me/app"), UID: "rp-uid"}
			if tc.discovery {
				prepare = func() (string, int64, error) {
					p, err := h.m.PrepareDiscovery(ctx, h.job)
					return p.SecretName, p.TokenID, err
				}
				labels[api.LabelJobType] = "discovery"
				delete(labels, api.LabelProject)
				owner.Kind, owner.Name, owner.UID = "RenovateJob", "rj", "rj-uid"
			}
			secretName, id, err := prepare()
			if err != nil {
				t.Fatal(err)
			}
			if d := cmp.Diff(tc.created, h.github.created); d != "" {
				t.Errorf("tokens asked for (-want +got):\n%s", d)
			}
			hostRules := empty
			if tc.own != nil {
				hostRules = rules(h.github.srv.URL, tc.own(h.github.srv.URL), tc.readToken)
			}
			want := []corev1.Secret{{
				ObjectMeta: metav1.ObjectMeta{Name: utils.GithubTokenSecretName("rj", id), Namespace: "ns", ResourceVersion: "1",
					Labels: labels, OwnerReferences: []metav1.OwnerReference{owner}},
				Immutable: new(true),
				Data:      map[string][]byte{"RENOVATE_TOKEN": []byte("ghs_1"), "RUN_HOST_RULES": []byte(hostRules)},
			}}
			got := h.secrets(t)
			if d := cmp.Diff(want, got); d != "" {
				t.Errorf("Secrets (-want +got):\n%s", d)
			}
			if id == 0 || len(got) != 1 || secretName != got[0].Name {
				t.Errorf("prepared Secret %q with token ID %d, want the Secret created and an ID", secretName, id)
			}
		})
	}
}

// Fails if a run whose tokens cannot all be handed out still gets one, or if
// the tokens created until then stay valid.
func TestARunThatCannotStartLeavesNoToken(t *testing.T) {
	for name, tc := range map[string]struct {
		project string
		inject  func(*harness)
		want    string
		revoked []string
	}{
		"the App is not on the repository": {"me/app", func(h *harness) { h.github.failAfter = 0 }, "creating the token: GitHub error", nil},
		"another account's repository": {"other/app", func(*harness) {},
			"creating the token: the App's installation does not hold other/app under that name", []string{"ghs_1"}},
		"no read-only token": {"me/app", func(h *harness) { h.github.failAfter = 1 }, "creating the read-only token: GitHub error", []string{"ghs_1"}},
		"no Secret": {"me/app", func(h *harness) {
			h.m.client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
				Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
					return errors.New("refused")
				},
			})
		}, "creating the token Secret: refused", []string{"ghs_1", "ghs_2"}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, nil, tc.project)
			tc.inject(h)
			if _, err := h.m.PrepareExecutor(context.Background(), h.job, tc.project); err == nil || !strings.HasPrefix(err.Error(), tc.want) {
				t.Errorf("got %v, want %q", err, tc.want)
			}
			if !slices.Equal(h.github.revoked, tc.revoked) {
				t.Errorf("revoked %v, want %v", h.github.revoked, tc.revoked)
			}
			if got := h.secrets(t); len(got) != 0 {
				t.Errorf("%d token Secrets left, want none", len(got))
			}
		})
	}
}

// Fails if the end of a run leaves one of its tokens or its Secret, touches
// another run's, or drops the only copy of a token GitHub did not revoke.
func TestTheEndOfARunRevokesItsTokens(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, nil, "me/app")
	first, err := h.m.PrepareExecutor(ctx, h.job, "me/app")
	if err != nil {
		t.Fatal(err)
	}
	second, err := h.m.PrepareExecutor(ctx, h.job, "me/app")
	if err != nil {
		t.Fatal(err)
	}

	h.github.revokeAnswer = http.StatusBadGateway
	if err := h.m.RevokeExecutor(ctx, h.job, "me/app", first.TokenID); err == nil {
		t.Error("revoking succeeded although GitHub answered 502")
	}
	if got := h.secrets(t); len(got) != 2 {
		t.Fatalf("%d token Secrets after a failed revoke, want both", len(got))
	}

	h.github.revokeAnswer = 0
	for range 2 { // again for a Job replayed after a restart
		if err := h.m.RevokeExecutor(ctx, h.job, "me/app", first.TokenID); err != nil {
			t.Fatal(err)
		}
	}
	if want := []string{"ghs_1", "ghs_2"}; !slices.Equal(h.github.revoked, want) {
		t.Errorf("revoked %v, want %v", h.github.revoked, want)
	}
	if got := h.secrets(t); len(got) != 1 || got[0].Name != second.SecretName {
		t.Errorf("Secrets left: %d, want only the second run's", len(got))
	}

	// 401: the token expired before its run ended.
	h.github.revokeAnswer = http.StatusUnauthorized
	if err := h.m.RevokeExecutor(ctx, h.job, "me/app", second.TokenID); err != nil {
		t.Errorf("revoking an expired token: %v", err)
	}
	if got := h.secrets(t); len(got) != 0 {
		t.Errorf("%d token Secrets left, want none", len(got))
	}
}
