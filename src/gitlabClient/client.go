// Package gitlabClient builds the client the operator calls the GitLab API
// with.
package gitlabClient

import (
	"errors"
	"fmt"
	"net/http"

	gitlab "gitlab.com/gitlab-org/api/client-go/v3"
)

// New builds a client for the GitLab API at endpoint, such as
// https://gitlab.com/api/v4, that authenticates with token and sends its
// requests through httpClient, which must not be nil. client-go adds /api/v4
// to an endpoint without it.
//
// A failed call is not retried. A redirect to another host or from https to
// http is refused, so the token never goes with it, and so is a redirect that
// would resend a POST, PUT or DELETE as a GET. A 404 error keeps GitLab's message and names the request.
func New(endpoint, token string, httpClient *http.Client) (*gitlab.Client, error) {
	guarded := *httpClient
	guarded.CheckRedirect = refuseUnsafeRedirects(httpClient.CheckRedirect)
	return gitlab.NewClient(token,
		gitlab.WithBaseURL(endpoint),
		gitlab.WithHTTPClient(&guarded),
		gitlab.WithoutRetries(),
		gitlab.WithMethodChangingRedirectsRefused(),
		gitlab.WithDetailedNotFoundErrors(),
	)
}

// refuseUnsafeRedirects wraps the redirect policy next, net/http's default when
// nil, so that a redirect to another host or from https to http fails: net/http
// keeps the Private-Token header on both.
func refuseUnsafeRedirects(next func(*http.Request, []*http.Request) error) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		if req.URL.Host != via[0].URL.Host {
			return fmt.Errorf("refused a redirect from %s to another host, %s", via[0].URL.Host, req.URL.Host)
		}
		if via[len(via)-1].URL.Scheme == "https" && req.URL.Scheme != "https" {
			return fmt.Errorf("refused a redirect of %s from https to %s", via[0].URL.Host, req.URL.Scheme)
		}
		if next != nil {
			return next(req, via)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
}
