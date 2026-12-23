package gitlabTokens

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/internal/policy"
	"renovate-operator/internal/utils"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	gitlab "gitlab.com/gitlab-org/api/client-go/v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const mintingValue = "glpat-minting"

// The JSON GitLab receives and sends, with the field names GitLab's API docs
// give. The fake decodes requests strictly, so a field the operator should
// not send fails the test.
type (
	wireScope struct {
		Access      string   `json:"access"`
		Permissions []string `json:"permissions"`
		GroupIDs    []int64  `json:"group_ids,omitempty"`
		ProjectIDs  []int64  `json:"project_ids,omitempty"`
	}
	wireCreate struct {
		Name           string      `json:"name"`
		Description    string      `json:"description"`
		ExpiresAt      string      `json:"expires_at"`
		GranularScopes []wireScope `json:"granular_scopes"`
	}
	wireTokenScope struct {
		Access      string   `json:"access"`
		Permissions []string `json:"permissions"`
		ProjectID   *int64   `json:"project_id"`
		GroupID     *int64   `json:"group_id"`
	}
	wireToken struct {
		ID             int64            `json:"id"`
		Name           string           `json:"name"`
		Revoked        bool             `json:"revoked"`
		Scopes         []string         `json:"scopes"`
		UserID         int64            `json:"user_id"`
		Active         bool             `json:"active"`
		ExpiresAt      string           `json:"expires_at,omitempty"`
		GranularScopes []wireTokenScope `json:"granular_scopes,omitempty"`
		Token          string           `json:"token,omitempty"`
	}
)

// fakeGitlab is GitLab's REST API as far as the minter uses it, served over
// HTTP so the operator's real client talks to it.
type fakeGitlab struct {
	t   *testing.T
	srv *httptest.Server

	mu       sync.Mutex
	self     wireToken
	groups   map[string]int64
	projects map[string]int64
	nextID   int64
	created  []wireCreate
	revoked  []int64
	// tokens created and not revoked, by value
	live map[string]int64
	// what GitLab answers to revoking these IDs instead of revoking them
	revokeAnswer map[int64]int
	// creates to answer with 502 Bad Gateway before creating tokens again
	failCreates int
	// holds token creates until released, when set
	hold *createHold
	// what GitLab answers to GET /personal_access_tokens/self instead of the
	// minting token, when set
	selfAnswer int
	// what GitLab answers to looking up a group or project instead, when set
	lookupAnswer int
	// what GitLab answers to a run token's next GET /user requests; 200 OK
	// answers the user, as every request after these does
	userAnswers []int
	// old path to new path of a moved group or project: GitLab answers the
	// old path with what is now at the new one
	moved map[string]string
	// called on each of a run token's GET /user requests, when set
	onUser func()
	// creates answer without the token's value
	noValue bool
	// the request, as "METHOD path", GitLab answers with 429, when set
	limited string
	// every request, in order, as "METHOD path [credential]"
	calls []string
}

func newFakeGitlab(t *testing.T) *fakeGitlab {
	f := &fakeGitlab{
		t:            t,
		self:         wireToken{ID: 100, Name: "minting", Active: true, UserID: 5, Scopes: []string{"api"}},
		groups:       map[string]int64{"team-a": 7},
		projects:     map[string]int64{"team-a/app": 42, "platform/presets": 9},
		nextID:       1000,
		live:         map[string]int64{},
		revokeAnswer: map[int64]int{},
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeGitlab) endpoint() string { return f.srv.URL + "/api/v4" }

// edit changes the fake's state between requests.
func (f *fakeGitlab) edit(change func(f *fakeGitlab)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

// takeCalls returns the requests so far and forgets them.
func (f *fakeGitlab) takeCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.calls
	f.calls = nil
	return c
}

func (f *fakeGitlab) createdTokens() []wireCreate {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.created)
}

func (f *fakeGitlab) revokedIDs() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.revoked)
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// createHold keeps each token create waiting, without holding the fake's
// lock, until release is closed. arrived receives one value per create.
type createHold struct {
	arrived chan struct{}
	release chan struct{}
}

func holdCreates(f *fakeGitlab, creates int) *createHold {
	hold := &createHold{arrived: make(chan struct{}, creates), release: make(chan struct{})}
	f.edit(func(f *fakeGitlab) { f.hold = hold })
	return hold
}

func (f *fakeGitlab) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost && r.URL.Path == "/api/v4/user/personal_access_tokens" {
		f.mu.Lock()
		hold := f.hold
		f.mu.Unlock()
		if hold != nil {
			hold.arrived <- struct{}{}
			<-hold.release
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	token := r.Header.Get("Private-Token")
	who := token
	if token == mintingValue {
		who = "minting"
	}
	path := strings.TrimPrefix(r.URL.EscapedPath(), "/api/v4")
	call := r.Method + " " + path
	if r.URL.RawQuery != "" {
		call += "?" + r.URL.RawQuery
	}
	f.calls = append(f.calls, call+" ["+who+"]")
	if call == f.limited {
		reply(w, http.StatusTooManyRequests, map[string]string{"message": "Rate limit exceeded"})
		return
	}

	// A run's token may only say who it is: that is all the minter asks.
	_, live := f.live[token]
	if token != mintingValue && (!live || r.Method != http.MethodGet || path != "/user") {
		reply(w, http.StatusUnauthorized, map[string]string{"message": "401 Unauthorized"})
		return
	}
	if token != mintingValue && f.onUser != nil {
		f.onUser()
	}
	if token != mintingValue && len(f.userAnswers) > 0 {
		status := f.userAnswers[0]
		f.userAnswers = f.userAnswers[1:]
		if status != http.StatusOK {
			reply(w, status, map[string]string{"message": http.StatusText(status)})
			return
		}
	}
	switch {
	case r.Method == http.MethodGet && path == "/personal_access_tokens/self" && f.selfAnswer != 0:
		reply(w, f.selfAnswer, map[string]string{"message": http.StatusText(f.selfAnswer)})
	case r.Method == http.MethodGet && path == "/personal_access_tokens/self":
		reply(w, http.StatusOK, f.self)
	case r.Method == http.MethodGet && path == "/user":
		reply(w, http.StatusOK, map[string]any{"id": 5, "username": "renovate-bot"})
	case r.Method == http.MethodPost && path == "/user/personal_access_tokens":
		f.create(w, r)
	case r.Method == http.MethodDelete && strings.HasPrefix(path, "/personal_access_tokens/"):
		f.revoke(w, strings.TrimPrefix(path, "/personal_access_tokens/"))
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/groups/"):
		f.lookup(w, strings.TrimPrefix(r.URL.Path, "/api/v4/groups/"), f.groups, "full_path")
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/projects/"):
		f.lookup(w, strings.TrimPrefix(r.URL.Path, "/api/v4/projects/"), f.projects, "path_with_namespace")
	default:
		f.t.Errorf("unexpected request to GitLab: %s", call)
		reply(w, http.StatusNotFound, map[string]string{"error": "404 Not Found"})
	}
}

func (f *fakeGitlab) create(w http.ResponseWriter, r *http.Request) {
	if f.failCreates > 0 {
		f.failCreates--
		reply(w, http.StatusBadGateway, map[string]string{"message": "502 Bad Gateway"})
		return
	}
	var body wireCreate
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		f.t.Errorf("decoding the create request: %v", err)
		reply(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	f.created = append(f.created, body)
	f.nextID++
	value := "glpat-run-" + strconv.FormatInt(f.nextID, 10)
	f.live[value] = f.nextID
	if f.noValue {
		value = ""
	}
	reply(w, http.StatusCreated, wireToken{
		ID: f.nextID, Name: body.Name, Active: true, UserID: 5, Scopes: []string{"granular"},
		ExpiresAt: body.ExpiresAt, Token: value,
	})
}

func (f *fakeGitlab) revoke(w http.ResponseWriter, rawID string) {
	id, err := strconv.ParseInt(rawID, 10, 64)
	if err != nil {
		f.t.Errorf("revoking token %q: not an ID", rawID)
		reply(w, http.StatusBadRequest, map[string]string{"error": "id is invalid"})
		return
	}
	switch status := f.revokeAnswer[id]; status {
	case 0:
	case http.StatusBadRequest:
		// GitLab's answer for another user's token, seen on gitlab.com.
		reply(w, status, map[string]string{"message": "400 Bad request - Not permitted to revoke"})
		return
	default:
		reply(w, status, map[string]string{"message": http.StatusText(status)})
		return
	}
	for v, lid := range f.live {
		if lid == id {
			delete(f.live, v)
			f.revoked = append(f.revoked, id)
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}
	reply(w, http.StatusNotFound, map[string]string{"message": "404 Not found"})
}

// lookup answers a group or project by ID or full path.
func (f *fakeGitlab) lookup(w http.ResponseWriter, key string, known map[string]int64, pathField string) {
	if f.lookupAnswer != 0 {
		reply(w, f.lookupAnswer, map[string]string{"message": http.StatusText(f.lookupAnswer)})
		return
	}
	if to, ok := f.moved[key]; ok {
		key = to
	}
	for p, id := range known {
		if key == p || key == strconv.FormatInt(id, 10) {
			reply(w, http.StatusOK, map[string]any{"id": id, pathField: p})
			return
		}
	}
	reply(w, http.StatusNotFound, map[string]string{"message": "404 Not Found"})
}

type harness struct {
	t      *testing.T
	client client.Client
	gitlab *fakeGitlab
	m      *minter
	clock  time.Time
}

// start is the time the harness's clock starts at.
var start = time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

func newHarness(t *testing.T, cfg *api.GitlabRunTokens, extra ...client.Object) *harness {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{api.AddToScheme, corev1.AddToScheme, batchv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	gitlab := newFakeGitlab(t)
	// The finalizer is the controller's, added before the first mint.
	job := &api.RenovateJob{
		ObjectMeta: metav1.ObjectMeta{Name: "rj", Namespace: "ns", UID: "rj-uid", Finalizers: []string{api.FinalizerGitlabTokenRevoke}},
		Spec: api.RenovateJobSpec{
			Provider:  &api.RenovateProvider{Name: "gitlab", Endpoint: gitlab.endpoint()},
			RunTokens: api.RunTokens{Gitlab: cfg},
		},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "minter", Namespace: "ns", Labels: map[string]string{api.LabelAllowRef: "true"}},
		Data:       map[string][]byte{"token": []byte(mintingValue)},
	}
	rp := &api.RenovateProject{
		ObjectMeta: metav1.ObjectMeta{
			Name: utils.RenovateProjectCRDName("rj", "team-a/app"), Namespace: "ns", UID: "rp-uid",
			Labels: map[string]string{api.LabelRenovateJob: "rj"},
		},
		Spec: api.RenovateProjectSpec{Project: "team-a/app"},
	}
	objs := append([]client.Object{job, secret, rp}, extra...)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&api.RenovateJob{}, &api.RenovateProject{}).Build()
	h := &harness{t: t, client: c, gitlab: gitlab, clock: start}
	h.m = &minter{client: c, reader: c, policy: policy.Policy{AllowedHosts: []string{"127.0.0.1"}}, newClient: ClientFactory(gitlab.srv.Client()),
		logger: logr.Discard(), now: func() time.Time { return h.clock }, acceptInterval: time.Millisecond, mintTimeout: mintTimeout}
	return h
}

func baseCfg() *api.GitlabRunTokens {
	return &api.GitlabRunTokens{SecretName: "minter", TokenSecretKey: "token"}
}

func (h *harness) job() *api.RenovateJob {
	h.t.Helper()
	j := &api.RenovateJob{}
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "rj"}, j); err != nil {
		h.t.Fatal(err)
	}
	return j
}

func (h *harness) project() *api.RenovateProject {
	h.t.Helper()
	rp := &api.RenovateProject{}
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: utils.RenovateProjectCRDName("rj", "team-a/app")}, rp); err != nil {
		h.t.Fatal(err)
	}
	return rp
}

func (h *harness) preflight() *metav1.Condition {
	h.t.Helper()
	j := h.job()
	if err := h.m.Preflight(context.Background(), j, j); err != nil {
		h.t.Fatal(err)
	}
	return meta.FindStatusCondition(h.job().Status.Conditions, api.ConditionCredentialsReady)
}

// wantDefaultScopes is what a run of team-a/app (ID 42) gets from an api
// minting token with no options, as the design lists it.
func wantDefaultScopes() []wireScope {
	return []wireScope{
		{Access: "selected_memberships", ProjectIDs: []int64{42}, Permissions: wantRenovatedProject},
		{Access: "all_memberships", Permissions: wantRead},
		{Access: "user", Permissions: []string{"read_user"}},
		{Access: "instance", Permissions: []string{"read_metadata", "read_user"}},
	}
}

// wantDiscoveryScopes is what a discovery run gets from an api minting token
// with no options, as the design lists it.
func wantDiscoveryScopes() []wireScope {
	return []wireScope{
		{Access: "all_memberships", Permissions: wantRead},
		{Access: "user", Permissions: []string{"read_project", "read_user"}},
		{Access: "instance", Permissions: []string{"read_metadata"}},
	}
}

func sent(scopes []wireScope) []api.GitlabSentScope {
	out := make([]api.GitlabSentScope, len(scopes))
	for i, b := range scopes {
		out[i] = api.GitlabSentScope{Access: b.Access, Permissions: b.Permissions, GroupIDs: b.GroupIDs, ProjectIDs: b.ProjectIDs}
	}
	return out
}

// issuedAtStart is the record of token id, created with scopes when the
// harness's clock started.
func issuedAtStart(id int64, scopes []wireScope) *api.GitlabIssuedToken {
	at := metav1.NewTime(start)
	return &api.GitlabIssuedToken{ID: id, MintedAt: &at, ExpiresAt: "2026-12-20", Scopes: sent(scopes)}
}

// lagCache makes the minter's cached client show objs, RenovateJobs and
// RenovateProjects, as they are given until the minter writes them itself, as
// an informer cache can still show an object as it was before a write made a
// moment ago: only reads past the cache see that write.
func (h *harness) lagCache(objs ...client.Object) {
	var cached sync.Map
	key := func(obj client.Object, k client.ObjectKey) string { return fmt.Sprintf("%T %s", obj, k) }
	for _, obj := range objs {
		cached.Store(key(obj, client.ObjectKeyFromObject(obj)), obj.DeepCopyObject())
	}
	// fromCache fills obj from the cache and reports whether it lags for obj.
	fromCache := func(obj client.Object, k client.ObjectKey) bool {
		was, ok := cached.Load(key(obj, k))
		if ok {
			reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(was.(runtime.Object).DeepCopyObject()).Elem())
		}
		return ok
	}
	written := func(obj client.Object, err error) error {
		if err == nil {
			cached.Delete(key(obj, client.ObjectKeyFromObject(obj)))
		}
		return err
	}
	h.m.client = interceptor.NewClient(h.m.client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if fromCache(obj, k) {
				return nil
			}
			return c.Get(ctx, k, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if projects, ok := list.(*api.RenovateProjectList); ok {
				for i := range projects.Items {
					fromCache(&projects.Items[i], client.ObjectKeyFromObject(&projects.Items[i]))
				}
			}
			return nil
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			return written(obj, c.Update(ctx, obj, opts...))
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			return written(obj, c.Patch(ctx, obj, patch, opts...))
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			return written(obj, c.SubResource(sub).Update(ctx, obj, opts...))
		},
	})
}

// refuseSecrets makes the minter's creates of Secrets fail with err.
func (h *harness) refuseSecrets(err error) {
	h.m.client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*corev1.Secret); ok {
				return err
			}
			return c.Create(ctx, obj, opts...)
		},
	})
}

func diffCalls(t *testing.T, got, want []string) {
	t.Helper()
	if d := cmp.Diff(want, got, cmpopts.EquateEmpty()); d != "" {
		t.Errorf("calls to GitLab (-want +got):\n%s", d)
	}
}

func diffRevoked(t *testing.T, got, want []int64) {
	t.Helper()
	if d := cmp.Diff(want, got, cmpopts.EquateEmpty()); d != "" {
		t.Errorf("tokens revoked in GitLab (-want +got):\n%s", d)
	}
}

func condition(t *testing.T, c *metav1.Condition, status metav1.ConditionStatus, reason, inMessage string) {
	t.Helper()
	if c == nil {
		t.Fatalf("no CredentialsReady condition, want %s/%s", status, reason)
	}
	if c.Status != status || c.Reason != reason || !strings.Contains(c.Message, inMessage) {
		t.Fatalf("CredentialsReady = %s/%s %q, want %s/%s with %q in the message", c.Status, c.Reason, c.Message, status, reason, inMessage)
	}
}

// Fails if the minting token is not recorded, with its expiry, if paths and
// IDs are not both resolved, or if an unchanged check looks them up or writes
// status again.
func TestPreflightReadyWithAnAPIToken(t *testing.T) {
	cfg := baseCfg()
	cfg.Read = &api.GitlabReadTargets{Groups: []api.GitlabRef{api.NewGitlabRefPath("team-a")}, Projects: []api.GitlabRef{api.NewGitlabRefID(9)}}
	h := newHarness(t, cfg)
	h.gitlab.edit(func(f *fakeGitlab) { f.self.ExpiresAt = "2027-03-01" })
	condition(t, h.preflight(), metav1.ConditionTrue, ReasonReady, `"minting" (id 100) of GitLab user 5`)
	st := h.job().Status.RunTokens.Gitlab
	if d := cmp.Diff(&api.GitlabResolvedTargets{
		MintingTokenID: 100, Endpoint: h.gitlab.endpoint(),
		Groups: map[string]int64{"team-a": 7}, Projects: map[string]int64{"9": 9},
	}, st.Resolved); d != "" {
		t.Errorf("resolved (-want +got):\n%s", d)
	}
	if d := cmp.Diff(&api.GitlabMintingTokenStatus{ID: 100, UserID: 5, Name: "minting", ExpiresAt: "2027-03-01"}, st.MintingToken); d != "" {
		t.Errorf("minting token (-want +got):\n%s", d)
	}
	diffCalls(t, h.gitlab.takeCalls(), []string{
		"GET /personal_access_tokens/self [minting]",
		"GET /groups/team-a?with_projects=false [minting]",
		"GET /projects/9 [minting]",
	})

	rv := h.job().ResourceVersion
	h.preflight()
	diffCalls(t, h.gitlab.takeCalls(), []string{"GET /personal_access_tokens/self [minting]"})
	if got := h.job().ResourceVersion; got != rv {
		t.Errorf("an unchanged check rewrote the status: resourceVersion %s, was %s", got, rv)
	}
}

// Fails if IDs cached with another minting token, or for another GitLab, are
// trusted: the new token may see other groups, and another GitLab has other
// IDs for the same paths.
func TestPreflightLooksUpAgainWhatWasCachedWithSomethingElse(t *testing.T) {
	cases := map[string]struct {
		change  func(*harness)
		tokenID int64
	}{
		"another minting token": {func(h *harness) { h.gitlab.edit(func(f *fakeGitlab) { f.self.ID = 101 }) }, 101},
		"another endpoint": {func(h *harness) {
			j := h.job()
			j.Status.RunTokens.Gitlab.Resolved.Endpoint = "https://gitlab.example.com/api/v4"
			if err := h.client.Status().Update(context.Background(), j); err != nil {
				h.t.Fatal(err)
			}
		}, 100},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := baseCfg()
			cfg.Read = &api.GitlabReadTargets{Groups: []api.GitlabRef{api.NewGitlabRefPath("team-a")}}
			h := newHarness(t, cfg)
			h.preflight()
			c.change(h)
			h.gitlab.takeCalls()
			h.preflight()
			diffCalls(t, h.gitlab.takeCalls(), []string{
				"GET /personal_access_tokens/self [minting]",
				"GET /groups/team-a?with_projects=false [minting]",
			})
			if d := cmp.Diff(&api.GitlabResolvedTargets{
				MintingTokenID: c.tokenID, Endpoint: h.gitlab.endpoint(), Groups: map[string]int64{"team-a": 7},
			}, h.job().Status.RunTokens.Gitlab.Resolved); d != "" {
				t.Errorf("resolved (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if the gitlab-resolve annotation set to "true" does not make the check
// look every group and project up again and record the IDs GitLab has now,
// also with the condition unchanged, or if it stays; or if another value does
// any of this.
func TestPreflightResolveAnnotation(t *testing.T) {
	const self, group = "GET /personal_access_tokens/self [minting]", "GET /groups/team-a?with_projects=false [minting]"
	cases := map[string]struct {
		value           string
		wantCalls       []string
		wantGroupID     int64
		wantAnnotations map[string]string
	}{
		"true":        {"true", []string{self, group}, 8, nil},
		"other value": {"yes", []string{self}, 7, map[string]string{api.TriggerGitlabResolveAnnotationKey: "yes"}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := baseCfg()
			cfg.Read = &api.GitlabReadTargets{Groups: []api.GitlabRef{api.NewGitlabRefPath("team-a")}}
			h := newHarness(t, cfg)
			h.preflight()
			// The group was replaced by another at the same path.
			h.gitlab.edit(func(f *fakeGitlab) { f.groups["team-a"] = 8 })
			j := h.job()
			j.Annotations = map[string]string{api.TriggerGitlabResolveAnnotationKey: c.value}
			if err := h.client.Update(context.Background(), j); err != nil {
				t.Fatal(err)
			}
			h.gitlab.takeCalls()
			h.preflight()
			diffCalls(t, h.gitlab.takeCalls(), c.wantCalls)
			j = h.job()
			if d := cmp.Diff(&api.GitlabResolvedTargets{
				MintingTokenID: 100, Endpoint: h.gitlab.endpoint(), Groups: map[string]int64{"team-a": c.wantGroupID},
			}, j.Status.RunTokens.Gitlab.Resolved); d != "" {
				t.Errorf("resolved (-want +got):\n%s", d)
			}
			if d := cmp.Diff(c.wantAnnotations, j.Annotations, cmpopts.EquateEmpty()); d != "" {
				t.Errorf("annotations (-want +got):\n%s", d)
			}
		})
	}
}

// lookupRefused is a harness whose job names group team-a, which GitLab
// refuses to look up.
func lookupRefused(t *testing.T) *harness {
	cfg := baseCfg()
	cfg.Read = &api.GitlabReadTargets{Groups: []api.GitlabRef{api.NewGitlabRefPath("team-a")}}
	h := newHarness(t, cfg)
	h.gitlab.edit(func(f *fakeGitlab) { f.lookupAnswer = http.StatusForbidden })
	return h
}

// Fails if a failed lookup is not reported as a failed request, or says more
// than which request failed and how GitLab answered: what changes from one
// attempt to the next would change the condition, and every change starts
// another check at once.
func TestPreflightReportsAFailedLookup(t *testing.T) {
	h := lookupRefused(t)
	if d := cmp.Diff(&metav1.Condition{
		Type: api.ConditionCredentialsReady, Status: metav1.ConditionFalse, Reason: ReasonGitlabRequestFailed,
		Message: "looking up groups and projects: GET " + h.gitlab.endpoint() + "/groups/team-a?with_projects=false: GitLab answered 403 Forbidden",
	}, h.preflight(), cmpopts.IgnoreFields(metav1.Condition{}, "LastTransitionTime")); d != "" {
		t.Errorf("CredentialsReady (-want +got):\n%s", d)
	}
}

// Fails if the same failed lookup writes status again on the next check.
func TestPreflightDoesNotRewriteTheSameFailedLookup(t *testing.T) {
	h := lookupRefused(t)
	h.preflight()
	rv := h.job().ResourceVersion
	h.preflight()
	if got := h.job().ResourceVersion; got != rv {
		t.Errorf("the same failure rewrote the status: resourceVersion %s, was %s", got, rv)
	}
}

func TestPreflightFailures(t *testing.T) {
	// Fails if an unknown target passes, or is reported for another reason.
	t.Run("unknown target", func(t *testing.T) {
		cfg := baseCfg()
		cfg.Read = &api.GitlabReadTargets{Projects: []api.GitlabRef{api.NewGitlabRefPath("nope/missing")}}
		h := newHarness(t, cfg)
		condition(t, h.preflight(), metav1.ConditionFalse, ReasonTargetNotFound, "nope/missing")
	})
	// Fails if a token GitLab rejects is reported as anything but invalid.
	t.Run("rejected minting token", func(t *testing.T) {
		h := newHarness(t, baseCfg())
		s := &corev1.Secret{}
		if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "minter"}, s); err != nil {
			t.Fatal(err)
		}
		s.Data["token"] = []byte("glpat-wrong")
		if err := h.client.Update(context.Background(), s); err != nil {
			t.Fatal(err)
		}
		condition(t, h.preflight(), metav1.ConditionFalse, ReasonMintingTokenInvalid, "GitLab rejects the minting token")
	})
	// Fails if a legacy token that cannot mint is accepted.
	t.Run("legacy token without api", func(t *testing.T) {
		h := newHarness(t, baseCfg())
		h.gitlab.edit(func(f *fakeGitlab) { f.self.Scopes = []string{"read_api"} })
		condition(t, h.preflight(), metav1.ConditionFalse, ReasonMintingTokenInsufficient, "the api scope")
	})
}

// Fails if a minting token that cannot be used is reported for the wrong
// reason: one read from a Secret without the allow-ref label, that GitLab
// reports revoked or inactive, or that GitLab refuses, is invalid and must be
// replaced; when GitLab fails or does not answer, the token may be fine and
// GitLab is unreachable.
func TestPreflightReportsAnUnusableMintingToken(t *testing.T) {
	const checking = "checking the minting token: "
	cases := map[string]struct {
		change  func(*harness)
		reason  string
		message string
	}{
		"Secret without the allow-ref label": {func(h *harness) {
			s := &corev1.Secret{}
			if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "minter"}, s); err != nil {
				h.t.Fatal(err)
			}
			s.Labels = nil
			if err := h.client.Update(context.Background(), s); err != nil {
				h.t.Fatal(err)
			}
		}, ReasonMintingTokenInvalid, `secret "minter" is not opted in to being referenced by a RenovateJob; label it renovate-operator.mogenius.com/allow-ref="true", or set policy.requireSecretRefOptIn=false to disable this check`},
		"revoked": {func(h *harness) { h.gitlab.edit(func(f *fakeGitlab) { f.self.Revoked = true }) },
			ReasonMintingTokenInvalid, `the minting token "minting" (id 100) is revoked or expired`},
		"inactive": {func(h *harness) { h.gitlab.edit(func(f *fakeGitlab) { f.self.Active = false }) },
			ReasonMintingTokenInvalid, `the minting token "minting" (id 100) is revoked or expired`},
		"GitLab fails": {func(h *harness) { h.gitlab.edit(func(f *fakeGitlab) { f.selfAnswer = http.StatusInternalServerError }) },
			ReasonGitlabRequestFailed, checking + "GET http://"},
		"GitLab forbids it": {func(h *harness) { h.gitlab.edit(func(f *fakeGitlab) { f.selfAnswer = http.StatusForbidden }) },
			ReasonMintingTokenInvalid, "/api/v4/personal_access_tokens/self: GitLab answered 403 Forbidden"},
		"not a personal access token": {func(h *harness) { h.gitlab.edit(func(f *fakeGitlab) { f.selfAnswer = http.StatusBadRequest }) },
			ReasonMintingTokenInvalid, "/api/v4/personal_access_tokens/self: GitLab answered 400 Bad Request"},
		"GitLab does not answer": {func(h *harness) { h.gitlab.srv.Close() },
			ReasonGitlabRequestFailed, "/api/v4/personal_access_tokens/self: no answer from GitLab, the operator's log has the error"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			c.change(h)
			condition(t, h.preflight(), metav1.ConditionFalse, c.reason, c.message)
		})
	}
}

// Fails if the token is handed out before it is recorded, if it can do more
// or less than the design says, or if its Secret is mutable.
func TestPrepareExecutor(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	h.gitlab.takeCalls()
	prepared, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	if err != nil {
		t.Fatal(err)
	}
	diffCalls(t, h.gitlab.takeCalls(), []string{
		"GET /personal_access_tokens/self [minting]",
		"GET /projects/team-a%2Fapp [minting]",
		"POST /user/personal_access_tokens [minting]",
		"GET /user [glpat-run-1001]",
		"GET /user [glpat-run-1001]",
		"GET /user [glpat-run-1001]",
	})
	// The description is wording only.
	if d := cmp.Diff([]wireCreate{{
		Name: "renovate:ns/rj:team-a/app", ExpiresAt: "2026-12-20", GranularScopes: wantDefaultScopes(),
	}}, h.gitlab.createdTokens(), cmpopts.IgnoreFields(wireCreate{}, "Description"), cmpopts.EquateEmpty()); d != "" {
		t.Errorf("token requests (-want +got):\n%s", d)
	}

	rp := h.project()
	if d := cmp.Diff(issuedAtStart(1001, wantDefaultScopes()), rp.Status.ExecutorToken, cmpopts.EquateEmpty()); d != "" {
		t.Errorf("recorded token (-want +got):\n%s", d)
	}
	if want := (Prepared{SecretName: "rj-gitlab-token-1001", TokenID: 1001}); prepared != want {
		t.Errorf("prepared %+v, want %+v", prepared, want)
	}
	if !controllerutil.ContainsFinalizer(rp, api.FinalizerGitlabTokenRevoke) {
		t.Errorf("RenovateProject finalizers %v, want %s", rp.Finalizers, api.FinalizerGitlabTokenRevoke)
	}

	secret := &corev1.Secret{}
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: prepared.SecretName}, secret); err != nil {
		t.Fatal(err)
	}
	if got := secret.Immutable; got == nil || !*got {
		immutable := "unset"
		if got != nil {
			immutable = strconv.FormatBool(*got)
		}
		t.Errorf("Secret immutable = %s, want true", immutable)
	}
	if d := cmp.Diff(map[string][]byte{"RENOVATE_TOKEN": []byte("glpat-run-1001")}, secret.Data); d != "" {
		t.Errorf("Secret data (-want +got):\n%s", d)
	}
}

// Fails if a run's token Secret is not owned by the run's RenovateProject or,
// for discovery, its RenovateJob, until the run's Job takes it over, each
// with its UID: the garbage collector goes by the UID, and deletes the Secret
// with its owner only if it is the owner's.
func TestATokenSecretIsOwnedByItsRun(t *testing.T) {
	owners := map[string][]metav1.OwnerReference{
		"executor": {{APIVersion: "renovate-operator.mogenius.com/v1alpha1", Kind: "RenovateProject",
			Name: utils.RenovateProjectCRDName("rj", "team-a/app"), UID: "rp-uid"}},
		"discovery": {{APIVersion: "renovate-operator.mogenius.com/v1alpha1", Kind: "RenovateJob", Name: "rj", UID: "rj-uid"}},
	}
	for _, tc := range prepares {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newHarness(t, baseCfg())
			h.preflight()
			if err := tc.prepare(ctx, h.m, h.job()); err != nil {
				t.Fatal(err)
			}
			key := client.ObjectKey{Namespace: "ns", Name: "rj-gitlab-token-1001"}
			owned := func() []metav1.OwnerReference {
				secret := &corev1.Secret{}
				if err := h.client.Get(ctx, key, secret); err != nil {
					t.Fatal(err)
				}
				return secret.OwnerReferences
			}
			if d := cmp.Diff(owners[tc.name], owned()); d != "" {
				t.Errorf("Secret owners before hand-over (-want +got):\n%s", d)
			}
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "run", Namespace: "ns", UID: "job-uid"}}
			if err := h.m.HandOver(ctx, key.Name, job); err != nil {
				t.Fatal(err)
			}
			if d := cmp.Diff([]metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "run", UID: "job-uid"}}, owned()); d != "" {
				t.Errorf("Secret owners after hand-over (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if a token left from an earlier run stays alive when the next run
// gets its own.
func TestPrepareExecutorRevokesAStaleTokenFirst(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	first, _ := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	second, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	if err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{first.TokenID})
	if got := h.project().Status.ExecutorToken.ID; got != second.TokenID {
		t.Errorf("recorded token %d, want the new one, %d", got, second.TokenID)
	}
}

// Fails if a run starts while the minting token is unchecked or refused.
func TestPrepareExecutorRefusesWhenNotReady(t *testing.T) {
	h := newHarness(t, baseCfg())
	if _, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("got %v, want ErrNotReady", err)
	}
	diffCalls(t, h.gitlab.takeCalls(), nil)
}

// Fails if a Job replayed after a restart revokes the newer run's token, or
// if revoking leaves the record active or the Secret behind.
func TestRevokeExecutorOnlyRevokesItsOwnToken(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, _ := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	if err := h.m.RevokeExecutor(context.Background(), h.job(), "team-a/app", prepared.TokenID+1); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), nil)
	if err := h.m.RevokeExecutor(context.Background(), h.job(), "team-a/app", prepared.TokenID); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{prepared.TokenID})
	rec := h.project().Status.ExecutorToken
	if rec.RevokedAt == nil || rec.AbandonedAt != nil {
		t.Errorf("record after revoke: revokedAt %v, abandonedAt %v; want revokedAt set only", rec.RevokedAt, rec.AbandonedAt)
	}
	err := h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: prepared.SecretName}, &corev1.Secret{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("getting the revoked token's Secret: %v, want not found", err)
	}
}

// Fails if the sweep revokes a token whose Job may not exist yet, a minute
// after it was created, or one whose Job is running, or keeps one whose Job
// is gone past the two minutes' grace; or if it releases the RenovateProject,
// which is not being deleted.
func TestSweepRevokesTokensWithoutARunningJob(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, _ := h.m.PrepareExecutor(ctx, h.job(), "team-a/app")
	sweep := func(wantRevoked []int64) {
		t.Helper()
		if err := h.m.Sweep(ctx, h.job()); err != nil {
			t.Fatal(err)
		}
		diffRevoked(t, h.gitlab.revokedIDs(), wantRevoked)
		if d := cmp.Diff([]string{api.FinalizerGitlabTokenRevoke}, h.project().Finalizers); d != "" {
			t.Errorf("finalizers of the RenovateProject (-want +got):\n%s", d)
		}
	}

	h.clock = h.clock.Add(time.Minute)
	sweep(nil)

	running := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "run", Namespace: "ns", Labels: map[string]string{
		api.LabelRenovateJob: "rj", api.LabelJobType: "executor",
	}, Annotations: map[string]string{api.ProjectAnnotationKey: "team-a/app"}}}
	if err := h.client.Create(ctx, running); err != nil {
		t.Fatal(err)
	}
	h.clock = h.clock.Add(time.Minute + time.Second)
	sweep(nil)

	if err := h.client.Delete(ctx, running); err != nil {
		t.Fatal(err)
	}
	sweep([]int64{prepared.TokenID})
}

// Fails if the sweep never revokes a token whose record has no time it was
// created at: such a token is past any grace period.
func TestSweepRevokesATokenRecordedWithoutItsTime(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, err := h.m.PrepareExecutor(ctx, h.job(), "team-a/app")
	if err != nil {
		t.Fatal(err)
	}
	rp := h.project()
	rp.Status.ExecutorToken.MintedAt = nil
	if err := h.client.Status().Update(ctx, rp); err != nil {
		t.Fatal(err)
	}
	if err := h.m.Sweep(ctx, h.job()); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{prepared.TokenID})
}

// Fails if a RenovateProject being deleted is held forever, or released
// before its token is revoked.
func TestSweepReleasesADeletedProjectAfterRevoking(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, _ := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	if err := h.client.Delete(context.Background(), h.project()); err != nil {
		t.Fatal(err)
	}
	if err := h.m.Sweep(context.Background(), h.job()); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{prepared.TokenID})
	err := h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: utils.RenovateProjectCRDName("rj", "team-a/app")}, &api.RenovateProject{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("getting the deleted RenovateProject: %v, want not found once its token is revoked", err)
	}
}

// Fails if discovery gets write, or its token is not recorded and revoked.
func TestDiscoveryTokenLifecycle(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, err := h.m.PrepareDiscovery(context.Background(), h.job())
	if err != nil {
		t.Fatal(err)
	}
	if d := cmp.Diff([]wireCreate{{
		Name: "renovate:ns/rj:discovery", ExpiresAt: "2026-12-20", GranularScopes: wantDiscoveryScopes(),
	}}, h.gitlab.createdTokens(), cmpopts.IgnoreFields(wireCreate{}, "Description"), cmpopts.EquateEmpty()); d != "" {
		t.Errorf("discovery token requests (-want +got):\n%s", d)
	}
	want := issuedAtStart(prepared.TokenID, wantDiscoveryScopes())
	if d := cmp.Diff(want, h.job().Status.RunTokens.Gitlab.DiscoveryToken); d != "" {
		t.Errorf("discovery record (-want +got):\n%s", d)
	}
	if err := h.m.RevokeDiscovery(context.Background(), h.job(), prepared.TokenID); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{prepared.TokenID})
	want.RevokedAt = want.MintedAt // the clock has not moved
	if d := cmp.Diff(want, h.job().Status.RunTokens.Gitlab.DiscoveryToken); d != "" {
		t.Errorf("discovery record after revoke (-want +got):\n%s", d)
	}
}

// Fails if deleting a RenovateJob leaves a token alive or a project held.
func TestFinalizeRevokesEverything(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	p1, _ := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	p2, _ := h.m.PrepareDiscovery(context.Background(), h.job())
	j := h.job()
	controllerutil.AddFinalizer(j, api.FinalizerGitlabTokenRevoke)
	if err := h.m.Finalize(context.Background(), j, j); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{p1.TokenID, p2.TokenID})
	if rp := h.project(); controllerutil.ContainsFinalizer(rp, api.FinalizerGitlabTokenRevoke) {
		t.Errorf("RenovateProject finalizers %v, want %s removed", rp.Finalizers, api.FinalizerGitlabTokenRevoke)
	}
	if j := h.job(); controllerutil.ContainsFinalizer(j, api.FinalizerGitlabTokenRevoke) {
		t.Errorf("RenovateJob finalizers %v, want %s removed", j.Finalizers, api.FinalizerGitlabTokenRevoke)
	}
}

// Fails if Finalize misjudges the minting token. Without its Secret, as in a
// namespace teardown, or when GitLab rejects it, it can revoke nothing, so
// every active token is recorded abandoned to expire and everything is
// released at once. When GitLab fails to check it, that says nothing about
// the token, so Finalize revokes. When GitLab does not answer, it ends
// nothing and keeps every finalizer, to try again, and so it does when the
// Kubernetes API fails to read the Secret.
func TestFinalizeGoesByTheMintingToken(t *testing.T) {
	ctx := context.Background()
	const self = "GET /personal_access_tokens/self [minting]"
	abandon := func(rec *api.GitlabIssuedToken) { rec.AbandonedAt = rec.MintedAt } // the clock has not moved
	revoke := func(rec *api.GitlabIssuedToken) { rec.RevokedAt = rec.MintedAt }
	cases := map[string]struct {
		change func(*harness)
		// the error, by the harness
		wantErr    func(*harness) string
		wantCalls  []string
		end        func(*api.GitlabIssuedToken)
		finalizers []string
	}{
		"its Secret is gone": {
			change: func(h *harness) {
				if err := h.client.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "minter"}}); err != nil {
					h.t.Fatal(err)
				}
			},
			end: abandon,
		},
		"its Secret cannot be read": {
			change: func(h *harness) {
				h.m.client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*corev1.Secret); ok {
							return apierrors.NewInternalError(errors.New("etcd is away"))
						}
						return c.Get(ctx, key, obj, opts...)
					},
				})
			},
			wantErr: func(*harness) string {
				return "revoking token 1001 of team-a/app: reading the minting token Secret minter: Internal error occurred: etcd is away"
			},
			end:        func(*api.GitlabIssuedToken) {},
			finalizers: []string{api.FinalizerGitlabTokenRevoke},
		},
		"GitLab rejects it": {
			change:    func(h *harness) { h.gitlab.edit(func(f *fakeGitlab) { f.selfAnswer = http.StatusUnauthorized }) },
			wantCalls: []string{self}, end: abandon,
		},
		"GitLab fails to check it": {
			change:    func(h *harness) { h.gitlab.edit(func(f *fakeGitlab) { f.selfAnswer = http.StatusInternalServerError }) },
			wantCalls: []string{self, "DELETE /personal_access_tokens/1001 [minting]", "DELETE /personal_access_tokens/1002 [minting]"},
			end:       revoke,
		},
		"GitLab does not answer": {
			change: func(h *harness) { h.gitlab.srv.Close() },
			wantErr: func(h *harness) string {
				return `revoking token 1001 of team-a/app: checking the minting token: Get "` + h.gitlab.endpoint() + `/personal_access_tokens/self": dial tcp ` +
					h.gitlab.srv.Listener.Addr().String() + ": connect: connection refused"
			},
			end:        func(*api.GitlabIssuedToken) {},
			finalizers: []string{api.FinalizerGitlabTokenRevoke},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			for _, tc := range prepares {
				if err := tc.prepare(ctx, h.m, h.job()); err != nil {
					t.Fatal(err)
				}
			}
			c.change(h)
			h.gitlab.takeCalls()

			j := h.job()
			var got, want string
			if err := h.m.Finalize(ctx, j, j); err != nil {
				got = err.Error()
			}
			if c.wantErr != nil {
				want = c.wantErr(h)
			}
			if got != want {
				t.Errorf("Finalize: %q, want %q", got, want)
			}
			diffCalls(t, h.gitlab.takeCalls(), c.wantCalls)
			executor, discovery := issuedAtStart(1001, wantDefaultScopes()), issuedAtStart(1002, wantDiscoveryScopes())
			c.end(executor)
			c.end(discovery)
			rp, j := h.project(), h.job()
			if d := cmp.Diff(executor, rp.Status.ExecutorToken); d != "" {
				t.Errorf("executor record (-want +got):\n%s", d)
			}
			if d := cmp.Diff(discovery, j.Status.RunTokens.Gitlab.DiscoveryToken); d != "" {
				t.Errorf("discovery record (-want +got):\n%s", d)
			}
			if d := cmp.Diff(c.finalizers, rp.Finalizers, cmpopts.EquateEmpty()); d != "" {
				t.Errorf("finalizers of the RenovateProject (-want +got):\n%s", d)
			}
			if d := cmp.Diff(c.finalizers, j.Finalizers, cmpopts.EquateEmpty()); d != "" {
				t.Errorf("finalizers of the RenovateJob (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if the minting token is sent to an endpoint the policy does not
// allow, as a RenovateJob's endpoint can become after its runs got tokens, or
// if that blocks deleting the RenovateJob.
func TestMintingTokenOnlyGoesToAnAllowedEndpoint(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, err := h.m.PrepareExecutor(ctx, h.job(), "team-a/app")
	if err != nil {
		t.Fatal(err)
	}
	h.gitlab.takeCalls()
	h.m.policy = policy.Policy{AllowedHosts: []string{"gitlab.example.com"}}
	const refused = `spec.provider.endpoint: host "127.0.0.1" is not allowed; add it to policy.allowedHosts (allowed: gitlab.example.com)`

	got := map[string]string{}
	note := func(op string, err error) {
		got[op] = "<nil>"
		if err != nil {
			got[op] = err.Error()
		}
	}
	_, err = h.m.PrepareExecutor(ctx, h.job(), "team-a/app")
	note("PrepareExecutor", err)
	_, err = h.m.PrepareDiscovery(ctx, h.job())
	note("PrepareDiscovery", err)
	note("RevokeExecutor", h.m.RevokeExecutor(ctx, h.job(), "team-a/app", prepared.TokenID))
	if d := cmp.Diff(map[string]string{
		"PrepareExecutor":  refused,
		"PrepareDiscovery": refused,
		"RevokeExecutor":   "revoking token 1001 of team-a/app: " + refused,
	}, got); d != "" {
		t.Errorf("errors (-want +got):\n%s", d)
	}

	j := h.job()
	controllerutil.AddFinalizer(j, api.FinalizerGitlabTokenRevoke)
	if err := h.m.Finalize(ctx, j, j); err != nil {
		t.Errorf("Finalize: %v", err)
	}
	if rp := h.project(); controllerutil.ContainsFinalizer(rp, api.FinalizerGitlabTokenRevoke) {
		t.Errorf("RenovateProject finalizers %v, want %s removed", rp.Finalizers, api.FinalizerGitlabTokenRevoke)
	}
	condition(t, h.preflight(), metav1.ConditionFalse, ReasonMintingTokenInvalid, refused)
	diffCalls(t, h.gitlab.takeCalls(), nil)
}

// Fails if a run gets a token after its RenovateJob stopped using
// runTokens.gitlab and Finalize released it: nothing would revoke that
// token, and its RenovateProject would keep a finalizer nobody removes. Also
// fails if the tokens recorded before are left active, or if Finalize calls
// GitLab: the spec no longer names a minting token.
func TestFinalizeEndsTheTokensOfAJobThatNoLongerUsesThem(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	before := h.job() // as a run read it, while the job still used the tokens
	executor, err := h.m.PrepareExecutor(ctx, before, "team-a/app")
	if err != nil {
		t.Fatal(err)
	}
	discovery, err := h.m.PrepareDiscovery(ctx, before)
	if err != nil {
		t.Fatal(err)
	}
	j := h.job()
	j.Spec.RunTokens.Gitlab = nil
	if err := h.client.Update(ctx, j); err != nil {
		t.Fatal(err)
	}
	h.gitlab.takeCalls()

	j = h.job()
	if err := h.m.Finalize(ctx, j, j); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if rec := h.project().Status.ExecutorToken; rec.ID != executor.TokenID || rec.AbandonedAt == nil || rec.RevokedAt != nil {
		t.Errorf("executor record %+v, want token %d abandoned", rec, executor.TokenID)
	}
	if rec := h.job().Status.RunTokens.Gitlab.DiscoveryToken; rec.ID != discovery.TokenID || rec.AbandonedAt == nil || rec.RevokedAt != nil {
		t.Errorf("discovery record %+v, want token %d abandoned", rec, discovery.TokenID)
	}
	if rp := h.project(); controllerutil.ContainsFinalizer(rp, api.FinalizerGitlabTokenRevoke) {
		t.Errorf("RenovateProject finalizers %v, want %s removed", rp.Finalizers, api.FinalizerGitlabTokenRevoke)
	}
	if j := h.job(); controllerutil.ContainsFinalizer(j, api.FinalizerGitlabTokenRevoke) {
		t.Errorf("RenovateJob finalizers %v, want %s removed", j.Finalizers, api.FinalizerGitlabTokenRevoke)
	}

	for _, tc := range prepares {
		const want = "the RenovateJob cannot get tokens for its runs at the moment: its tokens have been ended"
		if err := tc.prepare(ctx, h.m, before); !errors.Is(err, ErrNotReady) || err.Error() != want {
			t.Errorf("%s after Finalize: %v, want %q", tc.name, err, want)
		}
	}
	diffCalls(t, h.gitlab.takeCalls(), nil)
}

// setMintingToken changes the value in the minting token Secret.
func (h *harness) setMintingToken(value string) {
	h.t.Helper()
	s := &corev1.Secret{}
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: "minter"}, s); err != nil {
		h.t.Fatal(err)
	}
	s.Data["token"] = []byte(value)
	if err := h.client.Update(context.Background(), s); err != nil {
		h.t.Fatal(err)
	}
}

// Fails if a token GitLab has certainly expired is still sent to GitLab to be
// revoked, or one that may not have expired is not: with a minting token
// GitLab rejects, the sweep would fail on the first for ever.
func TestAnExpiredTokenIsNotSentToGitlab(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	if err != nil {
		t.Fatal(err)
	}
	if got := h.project().Status.ExecutorToken.ExpiresAt; got != "2026-12-20" {
		t.Fatalf("expiresAt %q, want 2026-12-20", got)
	}
	h.setMintingToken("glpat-wrong")
	h.gitlab.takeCalls()

	// The last moment the token may still be alive somewhere.
	h.clock = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	if err := h.m.Sweep(context.Background(), h.job()); err == nil {
		t.Errorf("Sweep: no error, want GitLab's 401")
	}
	diffCalls(t, h.gitlab.takeCalls(), []string{"DELETE /personal_access_tokens/" + strconv.FormatInt(prepared.TokenID, 10) + " [glpat-wrong]"})

	h.clock = h.clock.Add(time.Second)
	if err := h.m.Sweep(context.Background(), h.job()); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	diffCalls(t, h.gitlab.takeCalls(), nil)
	if rec := h.project().Status.ExecutorToken; rec.RevokedAt == nil || rec.AbandonedAt != nil {
		t.Errorf("record %+v, want revokedAt set only", rec)
	}
	err = h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: prepared.SecretName}, &corev1.Secret{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("getting the expired token's Secret: %v, want not found", err)
	}
}

// Fails if a RenovateProject being deleted gets a token: the sweep revokes and
// releases it at once, so the run would start with a revoked token, or it
// would hold up the deletion. The finalizer is an earlier run's.
func TestPrepareExecutorRefusesADeletedProject(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	rp := h.project()
	controllerutil.AddFinalizer(rp, api.FinalizerGitlabTokenRevoke)
	if err := h.client.Update(context.Background(), rp); err != nil {
		t.Fatal(err)
	}
	if err := h.client.Delete(context.Background(), rp); err != nil {
		t.Fatal(err)
	}
	h.gitlab.takeCalls()

	_, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	want := "the RenovateProject " + rp.Name + " is being deleted"
	if err == nil || err.Error() != want {
		t.Errorf("PrepareExecutor: %v, want %q", err, want)
	}
	diffCalls(t, h.gitlab.takeCalls(), nil)
}

// Fails if a run gets a token for the project GitLab finds at its path when
// that is another project, as after the project moved, or if the refusal is
// not recorded on the run's RenovateProject.
func TestPrepareExecutorRefusesAMovedProject(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	h.gitlab.edit(func(f *fakeGitlab) { f.moved = map[string]string{"team-a/app": "platform/presets"} })
	h.gitlab.takeCalls()

	_, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	const want = "project team-a/app resolves to platform/presets; refusing to mint for another project"
	if err == nil || err.Error() != want {
		t.Errorf("PrepareExecutor: %v, want %q", err, want)
	}
	diffCalls(t, h.gitlab.takeCalls(), []string{
		"GET /personal_access_tokens/self [minting]",
		"GET /projects/team-a%2Fapp [minting]",
	})
	failed := metav1.NewTime(h.clock)
	if d := cmp.Diff(&api.GitlabIssuedToken{MintedAt: &failed, Error: want}, h.project().Status.ExecutorToken); d != "" {
		t.Errorf("recorded token (-want +got):\n%s", d)
	}
}

// Fails if the sweep revokes a discovery token other than the one it found
// past the grace period: a newer run's, recorded after the sweep read the
// RenovateJob, whose Job may not exist yet.
func TestSweepRevokesOnlyTheDiscoveryTokenItChecked(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	old, err := h.m.PrepareDiscovery(context.Background(), h.job())
	if err != nil {
		t.Fatal(err)
	}
	h.clock = h.clock.Add(10 * time.Minute)
	stale := h.job()
	// A new discovery run revokes the old token and records its own.
	newer, err := h.m.PrepareDiscovery(context.Background(), h.job())
	if err != nil {
		t.Fatal(err)
	}

	if err := h.m.Sweep(context.Background(), stale); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{old.TokenID})
	if rec := h.job().Status.RunTokens.Gitlab.DiscoveryToken; rec.ID != newer.TokenID || !rec.Active() {
		t.Errorf("discovery record %+v, want token %d active", rec, newer.TokenID)
	}
}

// Fails if the sweep goes on calling GitLab after a call got no answer, each
// call perhaps waiting for the client's timeout on the reconciler's only
// worker, or stops after a call GitLab did answer. Finalize checks the
// minting token first, see TestFinalizeGoesByTheMintingToken.
func TestRevokingStopsWhenGitlabDoesNotAnswer(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*harness, []int64) {
		second := &api.RenovateProject{
			ObjectMeta: metav1.ObjectMeta{
				Name: utils.RenovateProjectCRDName("rj", "platform/presets"), Namespace: "ns",
				Labels: map[string]string{api.LabelRenovateJob: "rj"},
			},
			Spec: api.RenovateProjectSpec{Project: "platform/presets"},
		}
		h := newHarness(t, baseCfg(), second)
		h.preflight()
		for _, project := range []string{"team-a/app", "platform/presets"} {
			if _, err := h.m.PrepareExecutor(ctx, h.job(), project); err != nil {
				t.Fatal(err)
			}
		}
		h.clock = h.clock.Add(10 * time.Minute)
		// The tokens in the order the sweep and Finalize come to them.
		listed := &api.RenovateProjectList{}
		if err := h.client.List(ctx, listed, client.InNamespace("ns")); err != nil {
			t.Fatal(err)
		}
		var ids []int64
		for _, rp := range listed.Items {
			ids = append(ids, rp.Status.ExecutorToken.ID)
		}
		return h, ids
	}
	revokeErrors := func(err error) int {
		if err == nil {
			return 0
		}
		return strings.Count(err.Error(), "revoking token")
	}

	t.Run("an answer", func(t *testing.T) {
		h, ids := setup(t)
		h.gitlab.edit(func(f *fakeGitlab) { f.revokeAnswer[ids[0]] = http.StatusInternalServerError })
		if err := h.m.Sweep(ctx, h.job()); revokeErrors(err) != 1 {
			t.Errorf("Sweep: %v, want one error", err)
		}
		diffRevoked(t, h.gitlab.revokedIDs(), ids[1:])
	})
	t.Run("no answer", func(t *testing.T) {
		h, _ := setup(t)
		h.gitlab.srv.Close()
		if err := h.m.Sweep(ctx, h.job()); revokeErrors(err) != 1 {
			t.Errorf("Sweep: %v, want one error", err)
		}
	})
}

// Fails if a run gets a token from a minting token Preflight has not checked
// yet, as after the Secret was given another token: the cached IDs belong to
// the old one, and the new one may not be able to grant what runs need.
func TestPrepareWaitsUntilANewMintingTokenIsChecked(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	h.gitlab.edit(func(f *fakeGitlab) { f.self.ID = 101 })
	if _, err := h.m.PrepareExecutor(ctx, h.job(), "team-a/app"); !errors.Is(err, ErrNotReady) {
		t.Errorf("PrepareExecutor: %v, want ErrNotReady", err)
	}
	if _, err := h.m.PrepareDiscovery(ctx, h.job()); !errors.Is(err, ErrNotReady) {
		t.Errorf("PrepareDiscovery: %v, want ErrNotReady", err)
	}
	if created := h.gitlab.createdTokens(); len(created) != 0 {
		t.Errorf("created %d tokens, want none", len(created))
	}
	if rec := h.project().Status.ExecutorToken; rec != nil {
		t.Errorf("executor record %+v, want none: the run waits, it did not fail", rec)
	}

	h.preflight()
	if _, err := h.m.PrepareExecutor(ctx, h.job(), "team-a/app"); err != nil {
		t.Errorf("PrepareExecutor once the new token is checked: %v", err)
	}
}

// Fails if a token GitLab refuses to revoke (another bot's) is retried
// forever, recorded as revoked, or blocks deleting the RenovateJob.
func TestAnotherBotsTokenIsAbandoned(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, _ := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	h.gitlab.edit(func(f *fakeGitlab) { f.revokeAnswer[prepared.TokenID] = http.StatusBadRequest })

	if err := h.m.RevokeExecutor(context.Background(), h.job(), "team-a/app", prepared.TokenID); err != nil {
		t.Fatalf("RevokeExecutor: %v, want no error", err)
	}
	rec := h.project().Status.ExecutorToken
	if rec.Active() || rec.AbandonedAt == nil || rec.RevokedAt != nil {
		t.Errorf("record: revokedAt %v, abandonedAt %v; want abandonedAt set only", rec.RevokedAt, rec.AbandonedAt)
	}
	err := h.client.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: prepared.SecretName}, &corev1.Secret{})
	if !apierrors.IsNotFound(err) {
		t.Errorf("getting the abandoned token's Secret: %v, want not found", err)
	}

	second, _ := h.m.PrepareDiscovery(context.Background(), h.job())
	h.gitlab.edit(func(f *fakeGitlab) { f.revokeAnswer[second.TokenID] = http.StatusBadRequest })
	j := h.job()
	controllerutil.AddFinalizer(j, api.FinalizerGitlabTokenRevoke)
	if err := h.m.Finalize(context.Background(), j, j); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if d := h.job().Status.RunTokens.Gitlab.DiscoveryToken; d.RevokedAt != nil || d.AbandonedAt == nil {
		t.Errorf("discovery record: revokedAt %v, abandonedAt %v; want abandonedAt set only", d.RevokedAt, d.AbandonedAt)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), nil)
}

// Fails if a create GitLab answered with an error is sent again: GitLab may
// have created the token anyway, and a second create would make one that no
// status records, so nothing would revoke it.
func TestAFailedCreateIsNotSentAgain(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	h.gitlab.takeCalls()
	h.gitlab.edit(func(f *fakeGitlab) { f.failCreates = 1 })
	_, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
	if err == nil || !strings.Contains(err.Error(), "creating the token") {
		t.Fatalf("PrepareExecutor: %v, want an error about creating the token", err)
	}
	diffCalls(t, h.gitlab.takeCalls(), []string{
		"GET /personal_access_tokens/self [minting]",
		"GET /projects/team-a%2Fapp [minting]",
		"POST /user/personal_access_tokens [minting]",
	})
	// The run's record holds the error and no token.
	if rec := h.project().Status.ExecutorToken; rec == nil || rec.ID != 0 || !strings.Contains(rec.Error, "creating the token") {
		t.Errorf("recorded token %+v, want no token ID and the create error", rec)
	}
}

// Fails if GitLab's answer to a revoke is misread: 404 means the token is
// already gone, 400 that it is another user's, so it can only expire, and 401
// and 403 that the minting token is refused or lacks the permission, which must
// keep the record active so a later sweep tries again.
func TestRevokeExecutorReadsGitlabsAnswer(t *testing.T) {
	cases := map[string]struct {
		status        int
		wantErr       string
		wantRevoked   bool
		wantAbandoned bool
	}{
		"404, already gone":                 {status: http.StatusNotFound, wantRevoked: true},
		"400, another user's token":         {status: http.StatusBadRequest, wantAbandoned: true},
		"403, no permission to revoke":      {status: http.StatusForbidden, wantErr: "403"},
		"401, the minting token is refused": {status: http.StatusUnauthorized, wantErr: "401"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			prepared, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
			if err != nil {
				t.Fatal(err)
			}
			h.gitlab.edit(func(f *fakeGitlab) { f.revokeAnswer[prepared.TokenID] = c.status })

			err = h.m.RevokeExecutor(context.Background(), h.job(), "team-a/app", prepared.TokenID)
			switch {
			case c.wantErr == "" && err != nil:
				t.Fatalf("RevokeExecutor: %v, want no error", err)
			case c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)):
				t.Fatalf("RevokeExecutor: %v, want an error containing %q", err, c.wantErr)
			}
			rec := h.project().Status.ExecutorToken
			if got := rec.RevokedAt != nil; got != c.wantRevoked {
				t.Errorf("revokedAt %v, want set: %v", rec.RevokedAt, c.wantRevoked)
			}
			if got := rec.AbandonedAt != nil; got != c.wantAbandoned {
				t.Errorf("abandonedAt %v, want set: %v", rec.AbandonedAt, c.wantAbandoned)
			}
		})
	}
}

// markDeleting deletes the RenovateJob, which its finalizer holds, so it stays
// with a deletion timestamp.
func (h *harness) markDeleting() {
	h.t.Helper()
	if err := h.client.Delete(context.Background(), h.job()); err != nil {
		h.t.Fatal(err)
	}
}

// prepares are the two kinds of run that get a token, for tests that hold for
// both.
var prepares = []struct {
	name    string
	prepare func(context.Context, *minter, *api.RenovateJob) error
}{
	{"executor", func(ctx context.Context, m *minter, j *api.RenovateJob) error {
		_, err := m.PrepareExecutor(ctx, j, "team-a/app")
		return err
	}},
	{"discovery", func(ctx context.Context, m *minter, j *api.RenovateJob) error {
		_, err := m.PrepareDiscovery(ctx, j)
		return err
	}},
}

// Fails if a run of a RenovateJob being deleted, or gone, still gets a token:
// once Finalize has run, nothing would revoke it. The job passed in is read
// before the deletion, as the executor's can be, and the cache still shows it
// so, so the check must read the job past the cache.
func TestPrepareRefusesForADeletedJob(t *testing.T) {
	for _, tc := range prepares {
		for _, deletion := range []struct {
			name   string
			delete func(*harness)
		}{
			{"being deleted", (*harness).markDeleting},
			{"gone", func(h *harness) {
				j := h.job()
				j.Finalizers = nil
				if err := h.client.Update(context.Background(), j); err != nil {
					h.t.Fatal(err)
				}
				if err := h.client.Delete(context.Background(), j); err != nil {
					h.t.Fatal(err)
				}
			}},
		} {
			t.Run(tc.name+"/"+deletion.name, func(t *testing.T) {
				h := newHarness(t, baseCfg())
				h.preflight()
				before := h.job()
				h.lagCache(before)
				deletion.delete(h)
				h.gitlab.takeCalls()

				if err := tc.prepare(context.Background(), h.m, before); !isDeleting(err) {
					t.Fatalf("got %v, want ErrNotReady for the deletion", err)
				}
				diffCalls(t, h.gitlab.takeCalls(), nil)
			})
		}
	}
}

// isDeleting reports whether err is ErrNotReady for the job being deleted.
func isDeleting(err error) bool {
	return errors.Is(err, ErrNotReady) && strings.HasSuffix(err.Error(), ": it is being deleted")
}

// Fails if a mint does not wait for a running Finalize, or checks for the
// deletion before it waited: it would then mint after Finalize had revoked
// everything.
func TestAMintThatWaitedForFinalizeSeesTheDeletion(t *testing.T) {
	for _, tc := range prepares {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			before := h.job()
			lock := h.m.jobLock("ns", "rj")
			lock.Lock()

			done := make(chan error, 1)
			go func() { done <- tc.prepare(context.Background(), h.m, before) }()
			select {
			case err := <-done:
				lock.Unlock()
				t.Fatalf("the mint did not wait for Finalize, err: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			h.markDeleting()
			lock.Unlock()

			select {
			case err := <-done:
				if !isDeleting(err) {
					t.Fatalf("got %v, want ErrNotReady for the deletion", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("the mint did not finish")
			}
			if created := h.gitlab.createdTokens(); len(created) != 0 {
				t.Errorf("created %d tokens, want none", len(created))
			}
		})
	}
}

// Fails if the lock is shared between RenovateJobs: deleting one job would
// hold up the runs of every other job, in any namespace with the same name or
// in the same namespace.
func TestAnotherJobsFinalizeDoesNotHoldUpMints(t *testing.T) {
	for _, other := range []struct{ namespace, name string }{{"ns", "other"}, {"other", "rj"}} {
		t.Run(other.namespace+"/"+other.name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			lock := h.m.jobLock(other.namespace, other.name)
			lock.Lock()
			defer lock.Unlock()

			done := make(chan error, 1)
			go func() {
				_, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
				done <- err
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("PrepareExecutor: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("the mint waited for another job's lock")
			}
		})
	}
}

// Fails if Finalize runs alongside a mint that is under way, or waits for it.
// Alongside, it would read the projects before the new token is recorded, and
// the token would never be revoked. Waiting, it would stall the reconciler's
// only worker while GitLab accepts the token. It skips, and its retry revokes
// the token.
func TestFinalizeSkipsWhileAMintIsUnderWayAndItsRetryRevokesTheToken(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	hold := holdCreates(h.gitlab, 1)

	minted := make(chan Prepared, 1)
	go func() {
		prepared, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
		if err != nil {
			t.Errorf("PrepareExecutor: %v", err)
		}
		minted <- prepared
	}()
	select {
	case <-hold.arrived:
	case <-time.After(2 * time.Second):
		close(hold.release)
		t.Fatal("the mint never reached GitLab")
	}
	h.markDeleting()

	finalized := make(chan error, 1)
	go func() {
		j := h.job()
		finalized <- h.m.Finalize(context.Background(), j, j)
	}()
	select {
	case err := <-finalized:
		if !errors.Is(err, ErrMintRunning) {
			close(hold.release)
			t.Fatalf("Finalize = %v while a mint was under way; want ErrMintRunning", err)
		}
	case <-time.After(2 * time.Second):
		close(hold.release)
		t.Fatal("Finalize waited for the mint")
	}
	close(hold.release)

	var prepared Prepared
	select {
	case prepared = <-minted:
	case <-time.After(2 * time.Second):
		t.Fatal("the mint did not finish")
	}
	diffRevoked(t, h.gitlab.revokedIDs(), nil)
	j := h.job()
	if err := h.m.Finalize(context.Background(), j, j); err != nil {
		t.Fatalf("Finalize retry: %v", err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{prepared.TokenID})
	if lock := h.m.jobLock("ns", "rj"); !lock.TryLock() {
		t.Error("Finalize left the job's lock held: every later call would wait or skip")
	} else {
		lock.Unlock()
	}
}

// Fails if the mints of one job wait for each other: the executor mints up to
// ten at once, and each waits for GitLab to accept its token.
func TestMintsOfOneJobRunTogether(t *testing.T) {
	second := &api.RenovateProject{
		ObjectMeta: metav1.ObjectMeta{
			Name: utils.RenovateProjectCRDName("rj", "platform/presets"), Namespace: "ns",
			Labels: map[string]string{api.LabelRenovateJob: "rj"},
		},
		Spec: api.RenovateProjectSpec{Project: "platform/presets"},
	}
	h := newHarness(t, baseCfg(), second)
	h.preflight()
	hold := holdCreates(h.gitlab, 2)

	var wg sync.WaitGroup
	for _, project := range []string{"team-a/app", "platform/presets"} {
		wg.Go(func() {
			if _, err := h.m.PrepareExecutor(context.Background(), h.job(), project); err != nil {
				t.Errorf("PrepareExecutor(%s): %v", project, err)
			}
		})
	}
	for range 2 {
		select {
		case <-hold.arrived:
		case <-time.After(2 * time.Second):
			close(hold.release)
			wg.Wait()
			t.Fatal("the second mint waited for the first")
		}
	}
	close(hold.release)
	wg.Wait()
}

// withConcurrentFinalizer makes another controller add example.com/other to
// the RenovateProject just before the minter's first patch of it, as if it had
// done so after the minter read the project. The cache does not show it until
// the minter writes the project.
func withConcurrentFinalizer(t *testing.T, h *harness) {
	t.Helper()
	var once sync.Once
	h.m.client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*api.RenovateProject); ok {
				once.Do(func() {
					current := &api.RenovateProject{}
					if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
						t.Errorf("reading the project: %v", err)
						return
					}
					controllerutil.AddFinalizer(current, "example.com/other")
					if err := c.Update(ctx, current); err != nil {
						t.Errorf("adding the other finalizer: %v", err)
					}
				})
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	h.lagCache(h.project())
}

// Fails if the minter patches the RenovateProject's finalizers without an
// optimistic lock: a merge patch replaces the whole list, so a finalizer
// another controller added since the minter read the project would be lost.
// Also fails if it reads the project again from the cache after the
// conflict: the cache may not show the other finalizer yet, and every retry
// would conflict again.
func TestFinalizerPatchesKeepAFinalizerAddedMeanwhile(t *testing.T) {
	t.Run("added by PrepareExecutor", func(t *testing.T) {
		h := newHarness(t, baseCfg())
		h.preflight()
		withConcurrentFinalizer(t, h)
		if _, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app"); err != nil {
			t.Fatal(err)
		}
		if d := cmp.Diff([]string{"example.com/other", api.FinalizerGitlabTokenRevoke}, h.project().Finalizers); d != "" {
			t.Errorf("finalizers (-want +got):\n%s", d)
		}
	})
	t.Run("removed by Finalize", func(t *testing.T) {
		h := newHarness(t, baseCfg())
		h.preflight()
		if _, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app"); err != nil {
			t.Fatal(err)
		}
		withConcurrentFinalizer(t, h)
		j := h.job()
		controllerutil.AddFinalizer(j, api.FinalizerGitlabTokenRevoke)
		if err := h.m.Finalize(context.Background(), j, j); err != nil {
			t.Fatalf("Finalize: %v", err)
		}
		if d := cmp.Diff([]string{"example.com/other"}, h.project().Finalizers); d != "" {
			t.Errorf("finalizers (-want +got):\n%s", d)
		}
	})
}

// Fails if a token that cannot be handed to its run is kept: when GitLab does
// not return its value, when the wait for GitLab to accept it fails, also
// because the operator stops meanwhile, when recording it fails, or when its
// Secret cannot be created. Nothing else would revoke it.
func TestATokenThatCannotBeHandedOutIsRevoked(t *testing.T) {
	refused := errors.New("refused")
	for _, failure := range []struct {
		name string
		// stop cancels the context the token is prepared with
		inject func(h *harness, stop context.CancelFunc)
		// the error, by kind of run
		want map[string]string
	}{
		{"GitLab does not return its value", func(h *harness, _ context.CancelFunc) {
			h.gitlab.edit(func(f *fakeGitlab) { f.noValue = true })
		}, map[string]string{"executor": "GitLab did not return the token it created", "discovery": "GitLab did not return the token it created"}},
		{"the operator stops before GitLab accepts it", func(h *harness, stop context.CancelFunc) {
			h.gitlab.edit(func(f *fakeGitlab) { f.onUser = stop })
		}, map[string]string{"executor": "GitLab did not accept the new token within 30s", "discovery": "GitLab did not accept the new token within 30s"}},
		{"GitLab does not accept it", func(h *harness, _ context.CancelFunc) {
			newClient := h.m.newClient
			h.m.newClient = func(endpoint, token string) (*gitlab.Client, error) {
				if token != mintingValue {
					return nil, refused
				}
				return newClient(endpoint, token)
			}
		}, map[string]string{"executor": "creating the GitLab client: refused", "discovery": "creating the GitLab client: refused"}},
		{"recording it fails", func(h *harness, _ context.CancelFunc) {
			h.m.client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
				SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
					return refused
				},
			})
		}, map[string]string{"executor": "recording the token: refused", "discovery": "recording the discovery token: refused"}},
		{"its Secret is not created", func(h *harness, _ context.CancelFunc) { h.refuseSecrets(refused) },
			map[string]string{"executor": "creating the token Secret: refused", "discovery": "creating the token Secret: refused"}},
	} {
		for _, tc := range prepares {
			t.Run(failure.name+"/"+tc.name, func(t *testing.T) {
				h := newHarness(t, baseCfg())
				h.preflight()
				ctx, stop := context.WithCancel(context.Background())
				defer stop()
				failure.inject(h, stop)

				if err := tc.prepare(ctx, h.m, h.job()); err == nil || err.Error() != failure.want[tc.name] {
					t.Errorf("got %v, want %q", err, failure.want[tc.name])
				}
				diffRevoked(t, h.gitlab.revokedIDs(), []int64{1001})
			})
		}
	}
}

// Fails if a new token counts as accepted before GitLab accepted it on three
// requests in a row: a 401 in between, from a node that does not know the
// token yet, starts the count again.
func TestANewTokenNeedsThreeAcceptsInARow(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	h.gitlab.edit(func(f *fakeGitlab) { f.userAnswers = []int{http.StatusOK, http.StatusUnauthorized} })
	h.gitlab.takeCalls()
	if _, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app"); err != nil {
		t.Fatal(err)
	}
	diffCalls(t, h.gitlab.takeCalls(), []string{
		"GET /personal_access_tokens/self [minting]",
		"GET /projects/team-a%2Fapp [minting]",
		"POST /user/personal_access_tokens [minting]",
		"GET /user [glpat-run-1001]",
		"GET /user [glpat-run-1001]",
		"GET /user [glpat-run-1001]",
		"GET /user [glpat-run-1001]",
		"GET /user [glpat-run-1001]",
	})
}

// Fails if a job that stopped using runTokens.gitlab keeps its
// CredentialsReady condition and token status once its tokens are ended, or
// drops them while its discovery token is active, before Finalize has ended
// it.
func TestPreflightForgetsAJobThatNoLongerUsesTokens(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	if _, err := h.m.PrepareDiscovery(ctx, h.job()); err != nil {
		t.Fatal(err)
	}
	j := h.job()
	j.Spec.RunTokens.Gitlab = nil
	if err := h.client.Update(ctx, j); err != nil {
		t.Fatal(err)
	}
	before := h.job().Status

	j = h.job()
	if err := h.m.Preflight(ctx, j, j); err != nil {
		t.Fatal(err)
	}
	if d := cmp.Diff(before, h.job().Status); d != "" {
		t.Errorf("status while the discovery token is active (-want +got):\n%s", d)
	}

	j = h.job()
	if err := h.m.Finalize(ctx, j, j); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	j = h.job()
	if err := h.m.Preflight(ctx, j, j); err != nil {
		t.Fatal(err)
	}
	if d := cmp.Diff(api.RenovateJobStatus{}, h.job().Status, cmpopts.EquateEmpty()); d != "" {
		t.Errorf("status once the tokens are ended (-want +got):\n%s", d)
	}
}

// Fails if the sweep revokes a discovery token within the grace period, when
// its Job may not exist yet, or while its discovery Job runs, or keeps one
// past the grace period with no running discovery Job.
func TestSweepRevokesADiscoveryTokenWithoutARunningJob(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, err := h.m.PrepareDiscovery(ctx, h.job())
	if err != nil {
		t.Fatal(err)
	}
	if err := h.m.Sweep(ctx, h.job()); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), nil)

	running := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "discovery", Namespace: "ns", Labels: map[string]string{
		api.LabelRenovateJob: "rj", api.LabelJobType: "discovery",
	}}}
	if err := h.client.Create(ctx, running); err != nil {
		t.Fatal(err)
	}
	h.clock = h.clock.Add(10 * time.Minute)
	if err := h.m.Sweep(ctx, h.job()); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), nil)

	if err := h.client.Delete(ctx, running); err != nil {
		t.Fatal(err)
	}
	if err := h.m.Sweep(ctx, h.job()); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{prepared.TokenID})
}

// Fails if the sweep takes a finished Job for a running one, and keeps its
// token alive until it expires, or a running Job for a finished one. A Job
// being deleted is finished.
func TestSweepRevokesTheTokenOfAFinishedJob(t *testing.T) {
	ctx := context.Background()
	finished := func(kind batchv1.JobConditionType, status corev1.ConditionStatus) []batchv1.JobCondition {
		return []batchv1.JobCondition{{Type: kind, Status: status}}
	}
	cases := map[string]struct {
		conditions []batchv1.JobCondition
		deleting   bool
		revoked    bool
	}{
		"complete":           {conditions: finished(batchv1.JobComplete, corev1.ConditionTrue), revoked: true},
		"failed":             {conditions: finished(batchv1.JobFailed, corev1.ConditionTrue), revoked: true},
		"being deleted":      {deleting: true, revoked: true},
		"not yet complete":   {conditions: finished(batchv1.JobComplete, corev1.ConditionFalse)},
		"without conditions": {},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			prepared, err := h.m.PrepareExecutor(ctx, h.job(), "team-a/app")
			if err != nil {
				t.Fatal(err)
			}
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name: "run", Namespace: "ns",
					Labels:      map[string]string{api.LabelRenovateJob: "rj", api.LabelJobType: "executor"},
					Annotations: map[string]string{api.ProjectAnnotationKey: "team-a/app"},
				},
				Status: batchv1.JobStatus{Conditions: c.conditions},
			}
			if c.deleting {
				// held, so it stays while being deleted
				job.Finalizers = []string{"example.com/hold"}
			}
			if err := h.client.Create(ctx, job); err != nil {
				t.Fatal(err)
			}
			if c.deleting {
				if err := h.client.Delete(ctx, job); err != nil {
					t.Fatal(err)
				}
			}
			h.clock = h.clock.Add(10 * time.Minute)
			if err := h.m.Sweep(ctx, h.job()); err != nil {
				t.Fatal(err)
			}
			var want []int64
			if c.revoked {
				want = []int64{prepared.TokenID}
			}
			diffRevoked(t, h.gitlab.revokedIDs(), want)
		})
	}
}

// Fails if a token GitLab did not revoke loses what keeps it to be revoked
// later: its active record, its RenovateProject's finalizer, while the sweep
// revokes for the project's deletion or Finalize for the RenovateJob's, and
// the RenovateJob's finalizer. Once they are gone, nothing would revoke it.
func TestAFailedRevokeKeepsTheFinalizers(t *testing.T) {
	ctx := context.Background()
	for name, end := range map[string]func(*harness) error{
		"sweep": func(h *harness) error {
			if err := h.client.Delete(ctx, h.project()); err != nil {
				h.t.Fatal(err)
			}
			return h.m.Sweep(ctx, h.job())
		},
		"Finalize": func(h *harness) error {
			j := h.job()
			return h.m.Finalize(ctx, j, j)
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			prepared, err := h.m.PrepareExecutor(ctx, h.job(), "team-a/app")
			if err != nil {
				t.Fatal(err)
			}
			h.gitlab.edit(func(f *fakeGitlab) { f.revokeAnswer[prepared.TokenID] = http.StatusInternalServerError })

			err = end(h)
			want := "revoking token 1001 of team-a/app: DELETE " + h.gitlab.endpoint() + "/personal_access_tokens/1001: 500 {message: Internal Server Error}"
			if err == nil || err.Error() != want {
				t.Errorf("got %v, want %q", err, want)
			}
			rp := h.project()
			if d := cmp.Diff(issuedAtStart(1001, wantDefaultScopes()), rp.Status.ExecutorToken); d != "" {
				t.Errorf("recorded token (-want +got):\n%s", d)
			}
			if d := cmp.Diff([]string{api.FinalizerGitlabTokenRevoke}, rp.Finalizers); d != "" {
				t.Errorf("finalizers of the RenovateProject (-want +got):\n%s", d)
			}
			if d := cmp.Diff([]string{api.FinalizerGitlabTokenRevoke}, h.job().Finalizers); d != "" {
				t.Errorf("finalizers of the RenovateJob (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if a sweep with no token due reads the minting token or calls GitLab,
// or holds a RenovateProject being deleted whose token is ended: a namespace
// teardown deletes the minting Secret too, and the project would wait for it
// for ever.
func TestSweepWithNothingDueNeedsNoMintingToken(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	rp := h.project()
	controllerutil.AddFinalizer(rp, api.FinalizerGitlabTokenRevoke) // an earlier run's, whose token is ended
	if err := h.client.Update(ctx, rp); err != nil {
		t.Fatal(err)
	}
	for _, obj := range []client.Object{rp, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "minter"}}} {
		if err := h.client.Delete(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	h.gitlab.takeCalls()

	if err := h.m.Sweep(ctx, h.job()); err != nil {
		t.Errorf("Sweep: %v", err)
	}
	diffCalls(t, h.gitlab.takeCalls(), nil)
	if err := h.client.Get(ctx, client.ObjectKeyFromObject(rp), &api.RenovateProject{}); !apierrors.IsNotFound(err) {
		t.Errorf("getting the deleted RenovateProject: %v, want not found", err)
	}
}

// Fails if Finalize misses a token recorded a moment ago, which the cache does
// not show yet: it would release the RenovateJob, and nothing would revoke the
// token. What Finalize returns depends on when the cache catches up, so only
// the revoke is checked.
func TestFinalizeRevokesATokenTheCacheDoesNotShowYet(t *testing.T) {
	for _, tc := range prepares {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newHarness(t, baseCfg())
			h.preflight()
			cached := []client.Object{h.job(), h.project()}
			if err := tc.prepare(ctx, h.m, h.job()); err != nil {
				t.Fatal(err)
			}
			h.lagCache(cached...)
			j := h.job()
			_ = h.m.Finalize(ctx, j, j)
			diffRevoked(t, h.gitlab.revokedIDs(), []int64{1001})
		})
	}
}

// Fails if Finalize leaves the record of a token it revoked active when the
// cache does not show the token yet: for a RenovateJob that no longer uses
// runTokens.gitlab, the record would hold up dropping its status.
func TestFinalizeRecordsTheEndOfATokenTheCacheDoesNotShowYet(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	cached := h.project()
	if _, err := h.m.PrepareExecutor(ctx, h.job(), "team-a/app"); err != nil {
		t.Fatal(err)
	}
	h.lagCache(cached)
	j := h.job()
	if err := h.m.Finalize(ctx, j, j); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{1001})
	want := issuedAtStart(1001, wantDefaultScopes())
	want.RevokedAt = want.MintedAt
	if d := cmp.Diff(want, h.project().Status.ExecutorToken); d != "" {
		t.Errorf("record of the revoked token (-want +got):\n%s", d)
	}
}

// Fails if recording a token ended marks a newer run's token, recorded since
// the caller read the record: that token would never be revoked.
func TestRecordingATokenEndedLeavesANewerToken(t *testing.T) {
	ctx := context.Background()
	cases := map[string]struct {
		scopes func() []wireScope
		// end records token 1000 revoked
		end func(*harness)
		// record reads the run's token record
		record func(*harness) *api.GitlabIssuedToken
	}{
		"executor": {wantDefaultScopes,
			func(h *harness) { h.m.markRevoked(ctx, client.ObjectKeyFromObject(h.project()), 1000, false) },
			func(h *harness) *api.GitlabIssuedToken { return h.project().Status.ExecutorToken }},
		"discovery": {wantDiscoveryScopes,
			func(h *harness) {
				if err := h.m.markDiscoveryRevoked(ctx, h.job(), 1000, false); err != nil {
					h.t.Fatal(err)
				}
			},
			func(h *harness) *api.GitlabIssuedToken { return h.job().Status.RunTokens.Gitlab.DiscoveryToken }},
	}
	for _, tc := range prepares {
		c := cases[tc.name]
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			if err := tc.prepare(ctx, h.m, h.job()); err != nil {
				t.Fatal(err)
			}
			c.end(h)
			if d := cmp.Diff(issuedAtStart(1001, c.scopes()), c.record(h)); d != "" {
				t.Errorf("record of the newer token (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if a discovery token whose Secret could not be created is revoked but
// left recorded active.
func TestADiscoveryTokenWithoutItsSecretIsRecordedRevoked(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	h.refuseSecrets(errors.New("refused"))
	if _, err := h.m.PrepareDiscovery(context.Background(), h.job()); err == nil {
		t.Fatal("PrepareDiscovery succeeded, want an error")
	}
	want := issuedAtStart(1001, wantDiscoveryScopes())
	want.RevokedAt = want.MintedAt // the clock has not moved
	if d := cmp.Diff(want, h.job().Status.RunTokens.Gitlab.DiscoveryToken); d != "" {
		t.Errorf("discovery record (-want +got):\n%s", d)
	}
}

// Fails if a run fails, or gets a token, because the spec names a group or
// project the operator has not looked up yet, as right after it is added: the
// run waits for the next check to look it up.
func TestARunWaitsForAGroupNotLookedUpYet(t *testing.T) {
	for _, tc := range prepares {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			job := h.job()
			job.Spec.RunTokens.Gitlab.Read = &api.GitlabReadTargets{Groups: []api.GitlabRef{api.NewGitlabRefPath("team-b")}}

			if err := tc.prepare(context.Background(), h.m, job); !errors.Is(err, ErrNotReady) {
				t.Errorf("got %v, want %v", err, ErrNotReady)
			}
			if got := h.project().Status.ExecutorToken; got != nil {
				t.Errorf("project token record %+v, want none", got)
			}
			if got := h.gitlab.createdTokens(); len(got) != 0 {
				t.Errorf("created %d tokens, want none", len(got))
			}
		})
	}
}

// Fails if a run that fails before its token is handed out does not say why
// on its RenovateProject, or if saying so loses the record of a token that is
// still active and must be revoked later.
func TestAFailedRunSaysWhyOnItsProject(t *testing.T) {
	refused := errors.New("refused")
	cases := map[string]struct {
		inject func(*harness)
		// the record, by the error it carries
		want func(h *harness, err string) *api.GitlabIssuedToken
	}{
		"the previous run's token is not revoked": {func(h *harness) {
			if _, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app"); err != nil {
				h.t.Fatal(err)
			}
			h.gitlab.edit(func(f *fakeGitlab) { f.revokeAnswer[1001] = http.StatusInternalServerError })
		}, func(h *harness, err string) *api.GitlabIssuedToken {
			rec := issuedAtStart(1001, wantDefaultScopes())
			rec.Error = err
			return rec
		}},
		"the finalizer is not added": {func(h *harness) {
			h.m.client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
				Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
					return refused
				},
			})
		}, func(h *harness, err string) *api.GitlabIssuedToken {
			now := metav1.NewTime(h.clock)
			return &api.GitlabIssuedToken{MintedAt: &now, Error: err}
		}},
		"its Secret is not created": {func(h *harness) { h.refuseSecrets(refused) }, func(h *harness, err string) *api.GitlabIssuedToken {
			now := metav1.NewTime(h.clock)
			return &api.GitlabIssuedToken{MintedAt: &now, Error: err}
		}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			c.inject(h)

			_, err := h.m.PrepareExecutor(context.Background(), h.job(), "team-a/app")
			if err == nil {
				t.Fatal("PrepareExecutor succeeded, want an error")
			}
			if d := cmp.Diff(c.want(h, err.Error()), h.project().Status.ExecutorToken); d != "" {
				t.Errorf("project token record (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if revoking a discovery run's token leaves its Secret, which holds the
// token's value.
func TestRevokeDiscoveryDeletesItsSecret(t *testing.T) {
	h := newHarness(t, baseCfg())
	h.preflight()
	prepared, err := h.m.PrepareDiscovery(context.Background(), h.job())
	if err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKey{Namespace: "ns", Name: prepared.SecretName}
	if err := h.client.Get(context.Background(), key, &corev1.Secret{}); err != nil {
		t.Fatalf("getting the discovery token's Secret: %v", err)
	}
	if err := h.m.RevokeDiscovery(context.Background(), h.job(), prepared.TokenID); err != nil {
		t.Fatal(err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{prepared.TokenID})
	if err := h.client.Get(context.Background(), key, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Errorf("getting the revoked token's Secret: %v, want not found", err)
	}
}

// Fails if a RenovateProject keeps its token record once its job stopped
// using runTokens.gitlab and every token is ended, or if the records go
// while the project's token is active, before Finalize has ended it, also
// while the cache does not show that token yet.
func TestPreflightForgetsTheProjectsTokens(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	cached := h.project()
	if _, err := h.m.PrepareExecutor(ctx, h.job(), "team-a/app"); err != nil {
		t.Fatal(err)
	}
	j := h.job()
	j.Spec.RunTokens.Gitlab = nil
	if err := h.client.Update(ctx, j); err != nil {
		t.Fatal(err)
	}
	beforeJob, beforeProject := h.job().Status, h.project().Status

	h.lagCache(cached)
	j = h.job()
	if err := h.m.Preflight(ctx, j, j); err != nil {
		t.Fatal(err)
	}
	if d := cmp.Diff(beforeJob, h.job().Status); d != "" {
		t.Errorf("job status while the project's token is active (-want +got):\n%s", d)
	}
	if d := cmp.Diff(beforeProject, h.project().Status); d != "" {
		t.Errorf("project status while its token is active (-want +got):\n%s", d)
	}

	h.m.client = h.client // the cache catches up
	j = h.job()
	if err := h.m.Finalize(ctx, j, j); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	j = h.job()
	if err := h.m.Preflight(ctx, j, j); err != nil {
		t.Fatal(err)
	}
	if got := h.project().Status.ExecutorToken; got != nil {
		t.Errorf("project token record %+v once the tokens are ended, want none", got)
	}
	if d := cmp.Diff(api.RenovateJobStatus{}, h.job().Status, cmpopts.EquateEmpty()); d != "" {
		t.Errorf("job status once the tokens are ended (-want +got):\n%s", d)
	}
}

// projectNamed adds a RenovateProject to the harness's RenovateJob.
func projectNamed(project string) *api.RenovateProject {
	return &api.RenovateProject{
		ObjectMeta: metav1.ObjectMeta{
			Name: utils.RenovateProjectCRDName("rj", project), Namespace: "ns",
			Labels: map[string]string{api.LabelRenovateJob: "rj"},
		},
		Spec: api.RenovateProjectSpec{Project: project},
	}
}

// Fails if a token GitLab has expired cannot end without a usable minting
// token, or waits behind one that still needs it: its RenovateProject and
// RenovateJob would stay in Terminating for ever.
func TestExpiredTokensEndWithoutAMintingToken(t *testing.T) {
	ctx := context.Background()
	for name, expireAll := range map[string]bool{"one of two expired": false, "both expired": true} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, baseCfg(), projectNamed("platform/presets"))
			h.preflight()
			for _, project := range []string{"team-a/app", "platform/presets"} {
				if _, err := h.m.PrepareExecutor(ctx, h.job(), project); err != nil {
					t.Fatal(err)
				}
			}
			h.markDeleting()
			// Both are being deleted; the one listed first has the later expiry.
			listed := &api.RenovateProjectList{}
			if err := h.client.List(ctx, listed, client.InNamespace("ns")); err != nil {
				t.Fatal(err)
			}
			for i := range listed.Items {
				if err := h.client.Delete(ctx, &listed.Items[i]); err != nil {
					t.Fatal(err)
				}
			}
			live, expired := client.ObjectKeyFromObject(&listed.Items[0]), client.ObjectKeyFromObject(&listed.Items[1])
			if !expireAll {
				rp := &api.RenovateProject{}
				if err := h.client.Get(ctx, live, rp); err != nil {
					t.Fatal(err)
				}
				rp.Status.ExecutorToken.ExpiresAt = "2027-01-30"
				if err := h.client.Status().Update(ctx, rp); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.client.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "minter"}}); err != nil {
				t.Fatal(err)
			}
			h.clock = time.Date(2026, 12, 21, 0, 0, 1, 0, time.UTC)
			h.gitlab.takeCalls()

			if err := h.m.Sweep(ctx, h.job()); (err == nil) != expireAll {
				t.Errorf("Sweep: %v, want an error only for a token still needing the minting token", err)
			}
			if err := h.client.Get(ctx, expired, &api.RenovateProject{}); !apierrors.IsNotFound(err) {
				t.Errorf("getting the project whose token expired: %v, want not found", err)
			}
			if err := h.client.Get(ctx, live, &api.RenovateProject{}); apierrors.IsNotFound(err) != expireAll {
				t.Errorf("getting the first project: %v, want it gone only if its token expired", err)
			}
			diffCalls(t, h.gitlab.takeCalls(), nil)
		})
	}
}

// Fails if Finalize asks a GitLab that does not answer about tokens that have
// all expired: the RenovateJob would stay in Terminating until it answers.
func TestFinalizeNeedsNoGitlabForExpiredTokens(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	for _, tc := range prepares {
		if err := tc.prepare(ctx, h.m, h.job()); err != nil {
			t.Fatal(err)
		}
	}
	h.gitlab.srv.Close()
	h.clock = time.Date(2026, 12, 21, 0, 0, 1, 0, time.UTC)
	j := h.job()
	if err := h.m.Finalize(ctx, j, j); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if got := append(h.job().Finalizers, h.project().Finalizers...); len(got) != 0 {
		t.Errorf("finalizers left: %v, want none", got)
	}
}

// Fails if a discovery token created on one operator replica is recorded, or
// left alive, after another replica has ended the job's tokens and removed the
// finalizer: nothing would revoke it.
func TestADiscoveryTokenIsDiscardedOnceTheJobsTokensAreEnded(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	before := h.job()
	var once sync.Once
	h.gitlab.edit(func(f *fakeGitlab) {
		f.onUser = func() {
			once.Do(func() {
				j := h.job()
				j.Finalizers = nil
				if err := h.client.Update(ctx, j); err != nil {
					t.Errorf("removing the finalizer: %v", err)
				}
			})
		}
	})
	h.lagCache(before)

	if _, err := h.m.PrepareDiscovery(ctx, before); !errors.Is(err, ErrNotReady) {
		t.Errorf("PrepareDiscovery: %v, want ErrNotReady", err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{1001})
	if rec := h.job().Status.RunTokens.Gitlab.DiscoveryToken; rec != nil {
		t.Errorf("recorded %+v, want no discovery token", rec)
	}
}

// Fails if Finalize removes the RenovateJob's finalizer although another
// operator replica recorded a discovery token after Finalize had looked for
// one, or does not revoke it on its next try.
func TestFinalizeKeepsTheFinalizerForATokenRecordedMeanwhile(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg())
	h.preflight()
	var once sync.Once
	h.m.client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*api.RenovateJob); ok {
				once.Do(func() {
					other := &minter{client: h.client, reader: h.client, policy: h.m.policy, newClient: h.m.newClient,
						logger: logr.Discard(), now: h.m.now, acceptInterval: time.Millisecond, mintTimeout: mintTimeout}
					if _, err := other.PrepareDiscovery(ctx, h.job()); err != nil {
						t.Errorf("PrepareDiscovery on the other replica: %v", err)
					}
				})
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})

	j := h.job()
	if err := h.m.Finalize(ctx, j, j); !errors.Is(err, ErrMintRunning) {
		t.Fatalf("Finalize: %v, want ErrMintRunning", err)
	}
	if d := cmp.Diff([]string{api.FinalizerGitlabTokenRevoke}, h.job().Finalizers); d != "" {
		t.Errorf("finalizers of the RenovateJob (-want +got):\n%s", d)
	}
	j = h.job()
	if err := h.m.Finalize(ctx, j, j); err != nil {
		t.Fatalf("Finalize again: %v", err)
	}
	diffRevoked(t, h.gitlab.revokedIDs(), []int64{1001})
	if got := h.job().Finalizers; len(got) != 0 {
		t.Errorf("finalizers of the RenovateJob: %v, want none", got)
	}
}

// Fails if a GitLab that takes a request and never answers holds a run, and
// with it every other run of the tick, longer than mintTimeout, or if the
// project does not say why its run failed.
func TestAMintGivesUpOnAGitlabThatHangs(t *testing.T) {
	for _, tc := range prepares {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			h.m.mintTimeout = 300 * time.Millisecond
			// The fake client ignores the context, unlike a real one.
			h.m.client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			})
			hold := holdCreates(h.gitlab, 1)
			defer close(hold.release)

			done := make(chan error, 1)
			go func() { done <- tc.prepare(context.Background(), h.m, h.job()) }()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("got %v, want the deadline", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("still waiting for GitLab")
			}
			if tc.name != "executor" {
				return
			}
			if rec := h.project().Status.ExecutorToken; rec == nil || !strings.HasPrefix(rec.Error, "creating the token: ") {
				t.Errorf("recorded token %+v, want the create's error", rec)
			}
		})
	}
}

// Fails if a run fails because GitLab's rate limit was reached, whichever
// request reached it, instead of waiting; if the job asks GitLab again within
// the minute, or not after it; if its project says a run failed; or if another
// job waits too.
func TestARunWaitsOutGitlabsRateLimit(t *testing.T) {
	for _, limited := range []struct {
		request string
		// tokens revoked by then: the earlier run's, and one created in vain
		revoked []int64
		only    string
	}{
		{"GET /personal_access_tokens/self", nil, ""},
		{"DELETE /personal_access_tokens/1001", nil, ""},
		{"GET /projects/team-a%2Fapp", []int64{1001}, "executor"},
		{"POST /user/personal_access_tokens", []int64{1001}, ""},
		{"GET /user", []int64{1001, 1002}, ""},
	} {
		for _, tc := range prepares {
			if limited.only != "" && limited.only != tc.name {
				continue
			}
			t.Run(limited.request+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				h := newHarness(t, baseCfg())
				h.preflight()
				if err := tc.prepare(ctx, h.m, h.job()); err != nil {
					t.Fatal(err)
				}
				h.gitlab.edit(func(f *fakeGitlab) { f.limited = limited.request })

				if err := tc.prepare(ctx, h.m, h.job()); !errors.Is(err, ErrNotReady) || !strings.Contains(err.Error(), "Rate limit exceeded") {
					t.Fatalf("got %v, want ErrNotReady with GitLab's answer", err)
				}
				diffRevoked(t, h.gitlab.revokedIDs(), limited.revoked)
				if rec := h.project().Status.ExecutorToken; rec != nil && rec.Error != "" {
					t.Errorf("the project says its run failed: %s", rec.Error)
				}

				h.gitlab.edit(func(f *fakeGitlab) { f.limited = "" })
				h.gitlab.takeCalls()
				h.clock = h.clock.Add(59 * time.Second)
				if err := tc.prepare(ctx, h.m, h.job()); !errors.Is(err, ErrNotReady) {
					t.Errorf("after 59s: %v, want ErrNotReady", err)
				}
				diffCalls(t, h.gitlab.takeCalls(), nil)

				// Another job gets as far as finding itself gone.
				other := h.job()
				other.Name = "other"
				if err := tc.prepare(ctx, h.m, other); !isDeleting(err) {
					t.Errorf("another job: %v, want it not to wait for the rate limit", err)
				}

				h.clock = h.clock.Add(time.Second)
				if err := tc.prepare(ctx, h.m, h.job()); err != nil {
					t.Errorf("after a minute: %v, want a token", err)
				}
			})
		}
	}
}

// Fails if a sweep reads the minting token's Secret for every token it
// revokes instead of once.
func TestSweepReadsTheMintingTokenOnce(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t, baseCfg(), projectNamed("platform/presets"))
	h.preflight()
	for _, project := range []string{"team-a/app", "platform/presets"} {
		if _, err := h.m.PrepareExecutor(ctx, h.job(), project); err != nil {
			t.Fatal(err)
		}
	}
	h.clock = h.clock.Add(10 * time.Minute)
	reads := 0
	h.m.client = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Secret); ok {
				reads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	if err := h.m.Sweep(ctx, h.job()); err != nil {
		t.Fatal(err)
	}
	if got := len(h.gitlab.revokedIDs()); got != 2 || reads != 1 {
		t.Errorf("revoked %d tokens with %d reads of the Secret, want 2 with 1", got, reads)
	}
}

// Fails if a RenovateProject whose repository was found again while it was
// being deleted is gone once its token is revoked, until some later discovery,
// or if it comes back although its RenovateJob is being deleted.
func TestAProjectFoundAgainIsCreatedAnew(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		jobDeleted bool
		end        func(h *harness, j *api.RenovateJob) error
	}{
		"sweep":       {end: func(h *harness, j *api.RenovateJob) error { return h.m.Sweep(ctx, j) }},
		"job deleted": {jobDeleted: true, end: func(h *harness, j *api.RenovateJob) error { return h.m.Finalize(ctx, j, j) }},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, baseCfg())
			h.preflight()
			if _, err := h.m.PrepareExecutor(ctx, h.job(), "team-a/app"); err != nil {
				t.Fatal(err)
			}
			rp := h.project()
			rp.Annotations = map[string]string{api.RediscoveredAnnotationKey: "true"}
			if err := h.client.Update(ctx, rp); err != nil {
				t.Fatal(err)
			}
			if err := h.client.Delete(ctx, rp); err != nil {
				t.Fatal(err)
			}
			if tc.jobDeleted {
				h.markDeleting()
			}
			if err := tc.end(h, h.job()); err != nil {
				t.Fatal(err)
			}
			diffRevoked(t, h.gitlab.revokedIDs(), []int64{1001})
			got := &api.RenovateProject{}
			err := h.client.Get(ctx, client.ObjectKeyFromObject(rp), got)
			if tc.jobDeleted {
				if !apierrors.IsNotFound(err) {
					t.Errorf("getting the project: %v, want not found", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("getting the project: %v, want it created anew", err)
			}
			if !got.DeletionTimestamp.IsZero() || len(got.Finalizers)+len(got.Annotations) != 0 ||
				got.Spec.Project != "team-a/app" || got.Status.Status != api.JobStatusScheduled || got.Status.ExecutorToken != nil {
				t.Errorf("project %+v, want a new one, queued", got)
			}
		})
	}
}
