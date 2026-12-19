package gitProviderClients_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"renovate-operator/gitProviderClients"
	"renovate-operator/gitProviderClients/bitbucketProvider"
	"renovate-operator/gitProviderClients/forgejoProvider"
	"renovate-operator/gitProviderClients/giteaProvider"
	"renovate-operator/gitProviderClients/githubProvider"
	"renovate-operator/gitProviderClients/gitlabProvider"
)

// Fails if a provider's error for a repository that is gone is not
// recognisable: removing the webhooks of a deleted repository would then fail
// for good, and with it the RenovateJob's deletion.
func TestListingWebhooksOfAMissingRepoIsNotFound(t *testing.T) {
	status := http.StatusNotFound
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
	}))
	defer srv.Close()
	clients := map[string]gitProviderClients.GitProviderClient{
		"github":    &githubProvider.GitHubClient{Endpoint: srv.URL, HTTPClient: srv.Client()},
		"gitlab":    &gitlabProvider.GitLabClient{Endpoint: srv.URL, HTTPClient: srv.Client()},
		"gitea":     &giteaProvider.GiteaClient{Endpoint: srv.URL, HTTPClient: srv.Client()},
		"forgejo":   &forgejoProvider.ForgejoClient{Endpoint: srv.URL, HTTPClient: srv.Client()},
		"bitbucket": &bitbucketProvider.BitbucketClient{Endpoint: srv.URL, HTTPClient: srv.Client()},
	}

	for name, client := range clients {
		status = http.StatusNotFound
		if _, err := client.ListRepoWebhooks(context.Background(), "org/repo"); !gitProviderClients.IsNotFound(err) {
			t.Errorf("%s: a 404 gave %v, want a not-found error", name, err)
		}
		status = http.StatusInternalServerError
		if _, err := client.ListRepoWebhooks(context.Background(), "org/repo"); err == nil || gitProviderClients.IsNotFound(err) {
			t.Errorf("%s: a 500 gave %v, want an error other than not-found", name, err)
		}
	}
}
