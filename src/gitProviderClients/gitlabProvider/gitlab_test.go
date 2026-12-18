package gitlabProvider

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	api "renovate-operator/api/v1alpha1"
	"renovate-operator/gitProviderClients"
	"renovate-operator/gitlabClient"
	"strconv"
	"sync/atomic"
	"testing"
)

// wireHook is a project hook as the GitLab API sends it.
type wireHook struct {
	ID                  int64  `json:"id"`
	URL                 string `json:"url"`
	PushEvents          bool   `json:"push_events"`
	IssuesEvents        bool   `json:"issues_events"`
	MergeRequestsEvents bool   `json:"merge_requests_events"`
	NoteEvents          bool   `json:"note_events"`
	TagPushEvents       bool   `json:"tag_push_events"`
}

var withPush = api.WebhookTriggerEvents{Push: []api.PushTriggerEvent{api.PushDefaultBranch}}

// newTestClient returns a provider for the fake GitLab API served at
// serverURL, built the way the factory builds it.
func newTestClient(t *testing.T, serverURL string, triggers api.WebhookTriggerEvents) *GitLabClient {
	t.Helper()
	client, err := gitlabClient.New(serverURL+"/api/v4", "test-token", &http.Client{})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	return New(client, triggers)
}

// decodeBody returns a request's JSON body as a map, so a test sees exactly
// which fields were sent.
func decodeBody(t *testing.T, r *http.Request) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Errorf("decoding request body: %v", err)
	}
	return body
}

func TestGetRepositoryInfo(t *testing.T) {
	tests := []struct {
		name string
		body string
		want gitProviderClients.RepositoryInfo
	}{
		{
			name: "plain active repo",
			body: `{"archived": false}`,
			want: gitProviderClients.RepositoryInfo{},
		},
		{
			name: "fork",
			body: `{"forked_from_project": {"id": 1}}`,
			want: gitProviderClients.RepositoryInfo{Fork: true},
		},
		{
			name: "marked for deletion (deprecated field)",
			body: `{"marked_for_deletion_at": "2026-01-01"}`,
			want: gitProviderClients.RepositoryInfo{PendingDeletion: true},
		},
		{
			name: "marked for deletion",
			body: `{"marked_for_deletion_on": "2026-01-01"}`,
			want: gitProviderClients.RepositoryInfo{PendingDeletion: true},
		},
		{
			// GitLab's project entity documents the deletion date as a DateTime
			name: "marked for deletion with a timestamp",
			body: `{"marked_for_deletion_on": "2020-05-07T04:27:17.016Z"}`,
			want: gitProviderClients.RepositoryInfo{PendingDeletion: true},
		},
		{
			name: "not marked for deletion",
			body: `{"marked_for_deletion_at": null, "marked_for_deletion_on": null}`,
			want: gitProviderClients.RepositoryInfo{},
		},
		{
			name: "fork and pending deletion",
			body: `{"forked_from_project": {"id": 1}, "marked_for_deletion_at": "2026-01-01"}`,
			want: gitProviderClients.RepositoryInfo{Fork: true, PendingDeletion: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.EscapedPath() != "/api/v4/projects/group%2Frepo" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
				}
				if r.Header.Get("PRIVATE-TOKEN") != "test-token" {
					t.Errorf("expected PRIVATE-TOKEN 'test-token', got %q", r.Header.Get("PRIVATE-TOKEN"))
				}
				_, _ = w.Write([]byte(tt.body))
			}))
			defer srv.Close()

			got, err := newTestClient(t, srv.URL, api.WebhookTriggerEvents{}).GetRepositoryInfo(context.Background(), "group/repo")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("expected %+v, got %+v", tt.want, got)
			}
		})
	}
}

func TestListRepoWebhooks(t *testing.T) {
	hooks := []wireHook{
		{ID: 1, URL: "https://example.com/a", IssuesEvents: true, MergeRequestsEvents: true},
		{ID: 2, URL: "https://example.com/b", IssuesEvents: true, MergeRequestsEvents: true, PushEvents: true},
		{ID: 3, URL: "https://example.com/c", IssuesEvents: true, MergeRequestsEvents: true, NoteEvents: true},
		{ID: 4, URL: "https://example.com/d", IssuesEvents: true, MergeRequestsEvents: true, TagPushEvents: true},
		{ID: 5, URL: "https://example.com/e", IssuesEvents: true},
		{ID: 6, URL: "https://example.com/f", MergeRequestsEvents: true},
	}
	tests := []struct {
		name     string
		triggers api.WebhookTriggerEvents
		want     []gitProviderClients.Webhook
	}{
		{
			// up to date: issue + merge request events and nothing else
			name:     "job without push triggers",
			triggers: api.DefaultWebhookTriggerEvents(),
			want: []gitProviderClients.Webhook{
				{ID: "1", URL: "https://example.com/a", Active: true, EventsUpToDate: true},
				{ID: "2", URL: "https://example.com/b", Active: true, EventsUpToDate: false},
				{ID: "3", URL: "https://example.com/c", Active: true, EventsUpToDate: false},
				{ID: "4", URL: "https://example.com/d", Active: true, EventsUpToDate: false},
				{ID: "5", URL: "https://example.com/e", Active: true, EventsUpToDate: false},
				{ID: "6", URL: "https://example.com/f", Active: true, EventsUpToDate: false},
			},
		},
		{
			name:     "job with push triggers",
			triggers: withPush,
			want: []gitProviderClients.Webhook{
				{ID: "1", URL: "https://example.com/a", Active: true, EventsUpToDate: false},
				{ID: "2", URL: "https://example.com/b", Active: true, EventsUpToDate: true},
				{ID: "3", URL: "https://example.com/c", Active: true, EventsUpToDate: false},
				{ID: "4", URL: "https://example.com/d", Active: true, EventsUpToDate: false},
				{ID: "5", URL: "https://example.com/e", Active: true, EventsUpToDate: false},
				{ID: "6", URL: "https://example.com/f", Active: true, EventsUpToDate: false},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// subgroup paths must arrive URL-encoded as a single path segment
				if r.Method != http.MethodGet || r.URL.EscapedPath() != "/api/v4/projects/group%2Fsub%2Frepo1/hooks" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
				}
				if r.Header.Get("PRIVATE-TOKEN") != "test-token" {
					t.Errorf("expected private token header, got %q", r.Header.Get("PRIVATE-TOKEN"))
				}
				if got := r.URL.Query().Get("per_page"); got != "100" {
					t.Errorf("per_page = %q, want 100", got)
				}
				_ = json.NewEncoder(w).Encode(hooks)
			}))
			defer srv.Close()

			got, err := newTestClient(t, srv.URL, tt.triggers).ListRepoWebhooks(context.Background(), "group/sub/repo1")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("expected %+v, got %+v", tt.want, got)
			}
		})
	}
}

func TestListRepoWebhooksReadsEveryPage(t *testing.T) {
	// The fake serves at most pageSize hooks whatever per_page asks for
	// (GitLab's limit is 100), and names the next page in X-Next-Page while
	// there is one. GitLab also names it in a Link header, which the fake
	// leaves out.
	const pageSize = 2
	var hooks []wireHook
	for id := int64(1); id <= 5; id++ {
		hooks = append(hooks, wireHook{ID: id, URL: "https://example.com/" + strconv.FormatInt(id, 10), IssuesEvents: true, MergeRequestsEvents: true})
	}
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// a client that never asks for the next page would loop forever
		if requests.Add(1) > 10 {
			t.Errorf("more than 10 requests for 5 hooks; last query %q", r.URL.RawQuery)
			_, _ = w.Write([]byte(`[]`))
			return
		}
		page := 1
		if p := r.URL.Query().Get("page"); p != "" {
			page, _ = strconv.Atoi(p)
		}
		start := min((page-1)*pageSize, len(hooks))
		end := min(start+pageSize, len(hooks))
		if end < len(hooks) {
			w.Header().Set("X-Next-Page", strconv.Itoa(page+1))
		}
		_ = json.NewEncoder(w).Encode(hooks[start:end])
	}))
	defer srv.Close()

	got, err := newTestClient(t, srv.URL, api.WebhookTriggerEvents{}).ListRepoWebhooks(context.Background(), "org/repo1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []gitProviderClients.Webhook{
		{ID: "1", URL: "https://example.com/1", Active: true, EventsUpToDate: true},
		{ID: "2", URL: "https://example.com/2", Active: true, EventsUpToDate: true},
		{ID: "3", URL: "https://example.com/3", Active: true, EventsUpToDate: true},
		{ID: "4", URL: "https://example.com/4", Active: true, EventsUpToDate: true},
		{ID: "5", URL: "https://example.com/5", Active: true, EventsUpToDate: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("expected %+v, got %+v", want, got)
	}
}

// respondWithHook answers a create or update with the hook GitLab would
// return for the request body.
func respondWithHook(t *testing.T, w http.ResponseWriter, status int, body map[string]any) {
	t.Helper()
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(wireHook{
		ID:                  42,
		URL:                 body["url"].(string),
		IssuesEvents:        body["issues_events"] == true,
		MergeRequestsEvents: body["merge_requests_events"] == true,
		PushEvents:          body["push_events"] == true,
		NoteEvents:          body["note_events"] == true,
		TagPushEvents:       body["tag_push_events"] == true,
	})
}

func TestCreateRepoWebhook(t *testing.T) {
	tests := []struct {
		name     string
		triggers api.WebhookTriggerEvents
		want     map[string]any
	}{
		{
			// note and tag push events are sent as false, and push events too
			// unless the job triggers on them: GitLab subscribes to push
			// events when push_events is left out.
			name:     "job without push triggers",
			triggers: api.DefaultWebhookTriggerEvents(),
			want: map[string]any{
				"url": "https://example.com/webhook", "token": "secret", "push_events": false,
				"issues_events": true, "merge_requests_events": true, "note_events": false, "tag_push_events": false,
			},
		},
		{
			name:     "job with push triggers",
			triggers: withPush,
			want: map[string]any{
				"url": "https://example.com/webhook", "token": "secret", "push_events": true,
				"issues_events": true, "merge_requests_events": true, "note_events": false, "tag_push_events": false,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.EscapedPath() != "/api/v4/projects/org%2Frepo1/hooks" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
				}
				body := decodeBody(t, r)
				if !reflect.DeepEqual(body, tt.want) {
					t.Errorf("expected body %v, got %v", tt.want, body)
				}
				respondWithHook(t, w, http.StatusCreated, body)
			}))
			defer srv.Close()

			hook, err := newTestClient(t, srv.URL, tt.triggers).CreateRepoWebhook(context.Background(), "org/repo1", gitProviderClients.CreateWebhookOptions{
				URL:       "https://example.com/webhook",
				AuthToken: "secret",
				Active:    true,
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			want := gitProviderClients.Webhook{ID: "42", URL: "https://example.com/webhook", Active: true, EventsUpToDate: true}
			if *hook != want {
				t.Errorf("expected %+v, got %+v", want, *hook)
			}
		})
	}
}

func TestUpdateRepoWebhook(t *testing.T) {
	tests := []struct {
		name      string
		triggers  api.WebhookTriggerEvents
		authToken string
		want      map[string]any
	}{
		{
			name:      "with a token",
			triggers:  api.DefaultWebhookTriggerEvents(),
			authToken: "secret",
			want: map[string]any{
				"url": "https://example.com/webhook", "token": "secret", "push_events": false,
				"issues_events": true, "merge_requests_events": true, "note_events": false, "tag_push_events": false,
			},
		},
		{
			// an empty token would clear the hook's token in GitLab
			name:      "without a token, the hook's token is left as it is",
			triggers:  api.DefaultWebhookTriggerEvents(),
			authToken: "",
			want: map[string]any{
				"url": "https://example.com/webhook", "push_events": false,
				"issues_events": true, "merge_requests_events": true, "note_events": false, "tag_push_events": false,
			},
		},
		{
			name:      "job with push triggers",
			triggers:  withPush,
			authToken: "secret",
			want: map[string]any{
				"url": "https://example.com/webhook", "token": "secret", "push_events": true,
				"issues_events": true, "merge_requests_events": true, "note_events": false, "tag_push_events": false,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut || r.URL.EscapedPath() != "/api/v4/projects/org%2Frepo1/hooks/42" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
				}
				body := decodeBody(t, r)
				if !reflect.DeepEqual(body, tt.want) {
					t.Errorf("expected body %v, got %v", tt.want, body)
				}
				respondWithHook(t, w, http.StatusOK, body)
			}))
			defer srv.Close()

			hook, err := newTestClient(t, srv.URL, tt.triggers).UpdateRepoWebhook(context.Background(), "org/repo1", "42", gitProviderClients.CreateWebhookOptions{
				URL:       "https://example.com/webhook",
				AuthToken: tt.authToken,
				Active:    true,
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			want := gitProviderClients.Webhook{ID: "42", URL: "https://example.com/webhook", Active: true, EventsUpToDate: true}
			if *hook != want {
				t.Errorf("expected %+v, got %+v", want, *hook)
			}
		})
	}
}

func TestDeleteRepoWebhook(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.EscapedPath() != "/api/v4/projects/org%2Frepo1/hooks/42" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	if err := newTestClient(t, srv.URL, api.WebhookTriggerEvents{}).DeleteRepoWebhook(context.Background(), "org/repo1", "42"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestInvalidHookIDIsNotSent(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
	}))
	defer srv.Close()
	client := newTestClient(t, srv.URL, api.WebhookTriggerEvents{})

	_, updateErr := client.UpdateRepoWebhook(context.Background(), "org/repo1", "../1", gitProviderClients.CreateWebhookOptions{URL: "https://example.com/webhook"})
	deleteErr := client.DeleteRepoWebhook(context.Background(), "org/repo1", "../1")

	got := []string{"<nil>", "<nil>"}
	if updateErr != nil {
		got[0] = updateErr.Error()
	}
	if deleteErr != nil {
		got[1] = deleteErr.Error()
	}
	want := []string{
		`updating webhook: invalid hook ID: strconv.ParseInt: parsing "../1": invalid syntax`,
		`deleting webhook: invalid hook ID: strconv.ParseInt: parsing "../1": invalid syntax`,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("errors = %q, want %q", got, want)
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("requests = %d, want 0", n)
	}
}

// apiCalls are the provider's calls that reach GitLab, each for project
// org/repo1 and, where it takes one, hook 42.
var apiCalls = []struct {
	name string
	call func(context.Context, *GitLabClient) error
}{
	{"GetRepositoryInfo", func(ctx context.Context, c *GitLabClient) error {
		_, err := c.GetRepositoryInfo(ctx, "org/repo1")
		return err
	}},
	{"ListRepoWebhooks", func(ctx context.Context, c *GitLabClient) error {
		_, err := c.ListRepoWebhooks(ctx, "org/repo1")
		return err
	}},
	{"CreateRepoWebhook", func(ctx context.Context, c *GitLabClient) error {
		_, err := c.CreateRepoWebhook(ctx, "org/repo1", gitProviderClients.CreateWebhookOptions{URL: "https://example.com/webhook"})
		return err
	}},
	{"UpdateRepoWebhook", func(ctx context.Context, c *GitLabClient) error {
		_, err := c.UpdateRepoWebhook(ctx, "org/repo1", "42", gitProviderClients.CreateWebhookOptions{URL: "https://example.com/webhook"})
		return err
	}},
	{"DeleteRepoWebhook", func(ctx context.Context, c *GitLabClient) error {
		return c.DeleteRepoWebhook(ctx, "org/repo1", "42")
	}},
}

func TestAPIErrorsNameTheCall(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"message": "403 Forbidden"}`))
	}))
	defer srv.Close()
	client := newTestClient(t, srv.URL, api.WebhookTriggerEvents{})

	project := srv.URL + "/api/v4/projects/org%2Frepo1"
	want := map[string]string{
		"GetRepositoryInfo": "reading project: GET " + project + ": 403 {message: 403 Forbidden}",
		"ListRepoWebhooks":  "listing webhooks: GET " + project + "/hooks: 403 {message: 403 Forbidden}",
		"CreateRepoWebhook": "creating webhook: POST " + project + "/hooks: 403 {message: 403 Forbidden}",
		"UpdateRepoWebhook": "updating webhook: PUT " + project + "/hooks/42: 403 {message: 403 Forbidden}",
		"DeleteRepoWebhook": "deleting webhook: DELETE " + project + "/hooks/42: 403 {message: 403 Forbidden}",
	}
	for _, c := range apiCalls {
		t.Run(c.name, func(t *testing.T) {
			err := c.call(context.Background(), client)
			if err == nil || err.Error() != want[c.name] {
				t.Errorf("error = %v, want %q", err, want[c.name])
			}
		})
	}
}

func TestCancelledContextSendsNothing(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
	}))
	defer srv.Close()
	client := newTestClient(t, srv.URL, api.WebhookTriggerEvents{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	for _, c := range apiCalls {
		t.Run(c.name, func(t *testing.T) {
			before := requests.Load()
			if err := c.call(ctx, client); !errors.Is(err, context.Canceled) {
				t.Errorf("error = %v, want one matching context.Canceled", err)
			}
			if sent := requests.Load() - before; sent != 0 {
				t.Errorf("requests = %d, want 0", sent)
			}
		})
	}
}
