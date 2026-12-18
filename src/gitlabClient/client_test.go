package gitlabClient

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	gitlab "gitlab.com/gitlab-org/api/client-go/v3"
)

func newTestClient(t *testing.T, endpoint string) *gitlab.Client {
	t.Helper()
	client, err := New(endpoint, "test-token", &http.Client{})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return client
}

func TestFailedCallIsNotRetried(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	if _, _, err := newTestClient(t, srv.URL).Projects.GetProject("group/repo", nil); err == nil {
		t.Fatal("GetProject() error = nil, want one for GitLab answering 503")
	}
	if got := requests.Load(); got != 1 {
		t.Errorf("requests = %d, want 1", got)
	}
}

// roundTripCounter counts the requests sent through it.
type roundTripCounter struct{ requests atomic.Int64 }

func (c *roundTripCounter) RoundTrip(r *http.Request) (*http.Response, error) {
	c.requests.Add(1)
	return http.DefaultTransport.RoundTrip(r)
}

func TestRequestsGoThroughTheGivenHTTPClient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	transport := &roundTripCounter{}
	given := &http.Client{Transport: transport}
	client, err := New(srv.URL, "test-token", given)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, _, err := client.Projects.GetProject("group/repo", nil); err != nil {
		t.Fatalf("GetProject() error = %v", err)
	}
	if got := transport.requests.Load(); got != 1 {
		t.Errorf("requests through the given client = %d, want 1", got)
	}
	if given.CheckRedirect != nil {
		t.Error("New() set CheckRedirect on the given client, want it left unchanged")
	}
}

func TestEndpointGetsTheAPIPath(t *testing.T) {
	for name, suffix := range map[string]string{
		"bare host":           "",
		"trailing slash":      "/",
		"with /api/v4":        "/api/v4",
		"with /api/v4/ slash": "/api/v4/",
	} {
		t.Run(name, func(t *testing.T) {
			var path string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path = r.URL.EscapedPath()
				_, _ = w.Write([]byte(`{}`))
			}))
			defer srv.Close()

			if _, _, err := newTestClient(t, srv.URL+suffix).Projects.GetProject("group/repo", nil); err != nil {
				t.Fatalf("GetProject() error = %v", err)
			}
			if want := "/api/v4/projects/group%2Frepo"; path != want {
				t.Errorf("path = %q, want %q", path, want)
			}
		})
	}
}

func TestRedirectThatChangesTheMethodIsRefused(t *testing.T) {
	var deletes, followed atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v4/projects/group%2Frepo/hooks/1", func(w http.ResponseWriter, r *http.Request) {
		deletes.Add(1)
		http.Redirect(w, r, "/moved", http.StatusMovedPermanently)
	})
	mux.HandleFunc("/moved", func(w http.ResponseWriter, r *http.Request) {
		followed.Add(1)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// Followed, the DELETE would arrive as a GET, and the hook would be
	// reported deleted without having been.
	_, err := newTestClient(t, srv.URL).Projects.DeleteProjectHook("group/repo", 1)
	if !errors.Is(err, gitlab.ErrMethodChangingRedirect) {
		t.Errorf("DeleteProjectHook() error = %v, want ErrMethodChangingRedirect", err)
	}
	if got := deletes.Load(); got != 1 {
		t.Errorf("DELETE requests = %d, want 1", got)
	}
	if got := followed.Load(); got != 0 {
		t.Errorf("requests to the redirect target = %d, want 0", got)
	}
}

func TestRedirectToAnotherHostIsRefused(t *testing.T) {
	var tokens []string
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tokens = append(tokens, r.Header.Get("Private-Token"))
		_, _ = w.Write([]byte(`{}`))
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()

	if _, _, err := newTestClient(t, srv.URL).Projects.GetProject("group/repo", nil); err == nil {
		t.Error("GetProject() error = nil, want one for the redirect to another host")
	}
	if len(tokens) != 0 {
		t.Errorf("requests to the other host = %d, want 0", len(tokens))
	}
}

// schemeRedirector answers every request with a redirect to the same URL under
// the other scheme, and records the URLs asked for.
type schemeRedirector struct{ requests []string }

func (s *schemeRedirector) RoundTrip(r *http.Request) (*http.Response, error) {
	s.requests = append(s.requests, r.URL.String())
	target := *r.URL
	if target.Scheme = "http"; r.URL.Scheme == "http" {
		target.Scheme = "https"
	}
	return &http.Response{
		StatusCode: http.StatusTemporaryRedirect,
		Header:     http.Header{"Location": {target.String()}},
		Body:       http.NoBody,
		Request:    r,
	}, nil
}

func TestRedirectFromHTTPSToHTTPIsRefused(t *testing.T) {
	const path = "://gitlab.example.com/api/v4/projects/group%2Frepo"
	for name, tc := range map[string]struct {
		endpoint string
		want     []string
	}{
		"https endpoint": {"https://gitlab.example.com", []string{"https" + path}},
		// The upgrade is followed; the way back down is refused.
		"http endpoint": {"http://gitlab.example.com", []string{"http" + path, "https" + path}},
	} {
		t.Run(name, func(t *testing.T) {
			transport := &schemeRedirector{}
			client, err := New(tc.endpoint, "test-token", &http.Client{Transport: transport})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			if _, _, err := client.Projects.GetProject("group/repo", nil); err == nil {
				t.Error("GetProject() error = nil, want one for the redirect to http")
			}
			if !slices.Equal(transport.requests, tc.want) {
				t.Errorf("requests = %q, want %q", transport.requests, tc.want)
			}
		})
	}
}

func TestRedirectOnTheSameHostIsFollowed(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v4/projects/group%2Frepo", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/api/v4/projects/1", http.StatusMovedPermanently)
	})
	mux.HandleFunc("/api/v4/projects/1", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"id": 1}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	project, _, err := newTestClient(t, srv.URL).Projects.GetProject("group/repo", nil)
	if err != nil {
		t.Fatalf("GetProject() error = %v", err)
	}
	if project.ID != 1 {
		t.Errorf("project ID = %d, want 1", project.ID)
	}
}

func TestTheGivenRedirectPolicyStillApplies(t *testing.T) {
	var followed atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v4/projects/group%2Frepo", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/api/v4/projects/1", http.StatusMovedPermanently)
	})
	mux.HandleFunc("/api/v4/projects/1", func(w http.ResponseWriter, r *http.Request) {
		followed.Add(1)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	refuse := errors.New("no redirects")
	client, err := New(srv.URL, "test-token", &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return refuse },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, _, err := client.Projects.GetProject("group/repo", nil); !errors.Is(err, refuse) {
		t.Errorf("GetProject() error = %v, want the given policy's", err)
	}
	if got := followed.Load(); got != 0 {
		t.Errorf("requests to the redirect target = %d, want 0", got)
	}
}

func TestEndlessRedirectsStop(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, r.URL.Path, http.StatusFound)
	}))
	defer srv.Close()

	if _, _, err := newTestClient(t, srv.URL).Projects.GetProject("group/repo", nil); err == nil {
		t.Error("GetProject() error = nil, want one for the endless redirects")
	}
	if got := requests.Load(); got != 10 {
		t.Errorf("requests = %d, want 10", got)
	}
}

func TestNotFoundNamesTheRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"message": "404 Project Not Found"}`))
	}))
	defer srv.Close()

	_, _, err := newTestClient(t, srv.URL).Projects.ListProjectHooks("group/repo", nil)
	if !errors.Is(err, gitlab.ErrNotFound) {
		t.Errorf("ListProjectHooks() error = %v, want one matching ErrNotFound", err)
	}
	want := "GET " + srv.URL + "/api/v4/projects/group%2Frepo/hooks: 404 {message: 404 Project Not Found}"
	if err == nil || err.Error() != want {
		t.Errorf("ListProjectHooks() error = %v, want %q", err, want)
	}
}
