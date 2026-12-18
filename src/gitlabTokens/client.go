package gitlabTokens

import (
	"net/http"

	"renovate-operator/gitlabClient"

	gitlab "gitlab.com/gitlab-org/api/client-go/v3"
)

// NewClientFunc builds a GitLab client for an API endpoint, such as
// https://gitlab.com/api/v4, that authenticates with token.
type NewClientFunc func(endpoint, token string) (*gitlab.Client, error)

// ClientFactory returns the NewClientFunc the operator uses. Its clients come
// from gitlabClient.New, which does not retry: a retried create could make a
// second token that no status records, so nothing would revoke it.
func ClientFactory(httpClient *http.Client) NewClientFunc {
	return func(endpoint, token string) (*gitlab.Client, error) {
		return gitlabClient.New(endpoint, token, httpClient)
	}
}
