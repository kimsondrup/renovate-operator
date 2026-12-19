/*
Package webhookSync keeps repository webhooks on the Git platform in sync with
the projects of a RenovateJob. It is provider-agnostic: all platform access
goes through the gitProviderClients.GitProviderClient interface.

Sync is stateless: the operator's hooks are identified by the platform
endpoint path and the namespace/job parameters of their delivery URL, so no
bookkeeping is persisted between runs. The platform is the source of truth.

The host is deliberately excluded from that identity: it is configuration, not
identity. A hook whose identity matches but whose delivery URL differs is one
of ours that was written under a different base URL, and is reconciled in place
rather than duplicated.
*/
package webhookSync

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"

	"renovate-operator/gitProviderClients"

	"github.com/go-logr/logr"
)

// maxConcurrentRequests caps parallel platform API calls during a sync cycle.
const maxConcurrentRequests = 10

// Options configures a webhook sync run. The events a hook subscribes to are
// chosen by the provider client: each applies its own minimal set, which the
// factory derives from the job's webhook settings.
type Options struct {
	// WebhookURL is the full delivery URL (including namespace/job query
	// parameters). It identifies hooks managed by the operator.
	WebhookURL string
	// AuthToken is optional; providers attach it in their platform-specific way.
	AuthToken string
	// ForceAuthToken pushes AuthToken to hooks that are otherwise up to date.
	// The token is write-only on every platform, so a rotated token cannot be
	// detected by drift; this is how a rotation reaches the existing hooks.
	ForceAuthToken bool
}

// Sync ensures the operator's webhook exists on every project in desired and
// removes the operator's webhooks from the removed projects. Failures are
// logged and skipped, so one project never holds up the others.
//
// The returned map holds the error of every project whose ensure or removal
// failed, so the caller decides what to retry: a forced auth-token push the
// projects it pushed to, the deletion cleanup its removals.
func Sync(ctx context.Context, logger logr.Logger, client gitProviderClients.GitProviderClient, opts Options, desired []string, removed []string) map[string]error {
	var wg sync.WaitGroup
	semaphore := make(chan struct{}, maxConcurrentRequests)
	var errMu sync.Mutex
	failed := make(map[string]error)

	run := func(project, failure string, fn func() error) {
		wg.Add(1)
		semaphore <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-semaphore }()
			if err := fn(); err != nil {
				logger.Error(err, failure, "repo", project)
				errMu.Lock()
				failed[project] = err
				errMu.Unlock()
			}
		}()
	}

	for _, project := range desired {
		run(project, "failed to ensure webhook", func() error {
			return ensureWebhook(ctx, logger, client, opts, project)
		})
	}

	for _, project := range removed {
		run(project, "failed to remove webhook", func() error {
			return removeWebhook(ctx, logger, client, opts.WebhookURL, project)
		})
	}

	wg.Wait()
	return failed
}

// hookIdentity is the host-independent part of a delivery URL that marks a hook
// as belonging to one RenovateJob: the platform endpoint path plus the
// namespace/job parameters the webhook server routes on.
type hookIdentity struct {
	path      string
	job       string
	namespace string
}

// identityOf extracts the identity from a delivery URL. Values are compared
// parsed rather than as raw strings, because query parameter ordering is only
// guaranteed for URLs the operator built itself.
func identityOf(rawURL string) (hookIdentity, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return hookIdentity{}, err
	}
	query := parsed.Query()
	return hookIdentity{
		path:      strings.TrimSuffix(parsed.Path, "/"),
		job:       query.Get("job"),
		namespace: query.Get("namespace"),
	}, nil
}

// operatorHooks lists the project's hooks that have the identity of
// webhookURL.
func operatorHooks(ctx context.Context, client gitProviderClients.GitProviderClient, webhookURL, project string) ([]gitProviderClients.Webhook, error) {
	wanted, err := identityOf(webhookURL)
	if err != nil {
		return nil, fmt.Errorf("failed to parse webhook URL: %w", err)
	}
	hooks, err := client.ListRepoWebhooks(ctx, project)
	if err != nil {
		return nil, err
	}
	var ours []gitProviderClients.Webhook
	for _, hook := range hooks {
		if found, err := identityOf(hook.URL); err == nil && found == wanted {
			ours = append(ours, hook)
		}
	}
	return ours, nil
}

// ensureWebhook makes sure the operator's hook exists on the project with the
// desired configuration. An existing hook of ours whose delivery URL, event
// subscription or active state drifted is updated in place. The auth token is
// write-only on every platform and cannot be drift-checked. If the project has
// several hooks of ours, the first is kept and the others are deleted.
func ensureWebhook(ctx context.Context, logger logr.Logger, client gitProviderClients.GitProviderClient, opts Options, project string) error {
	desired := gitProviderClients.CreateWebhookOptions{
		URL:       opts.WebhookURL,
		AuthToken: opts.AuthToken,
		Active:    true,
	}

	ours, err := operatorHooks(ctx, client, opts.WebhookURL, project)
	if err != nil {
		return err
	}
	if len(ours) == 0 {
		hook, err := client.CreateRepoWebhook(ctx, project, desired)
		if err != nil {
			return err
		}
		logger.Info("created webhook on repo", "repo", project, "hookID", hook.ID)
		return nil
	}

	hook := ours[0]
	if hook.URL != opts.WebhookURL || !hook.Active || !hook.EventsUpToDate || opts.ForceAuthToken {
		if _, err := client.UpdateRepoWebhook(ctx, project, hook.ID, desired); err != nil {
			return err
		}
		switch {
		case hook.URL != opts.WebhookURL:
			logger.Info("updated webhook whose delivery URL changed", "repo", project, "hookID", hook.ID, "from", hook.URL, "to", opts.WebhookURL)
		case !hook.Active || !hook.EventsUpToDate:
			logger.Info("updated webhook whose configuration drifted", "repo", project, "hookID", hook.ID)
		default:
			// Nothing drifted, so this was a forced auth-token push.
			logger.Info("updated webhook auth token", "repo", project, "hookID", hook.ID)
		}
	}

	// A duplicate delivers every event a second time and keeps the settings it
	// was created with, since only the first hook is updated. It is deleted only
	// once the first is up to date, so a failed update never leaves the project
	// without a working hook. A delete that fails must not fail the ensure: a
	// forced auth-token push to the first hook would count as failed and be
	// repeated on every reconcile.
	for _, duplicate := range ours[1:] {
		if err := client.DeleteRepoWebhook(ctx, project, duplicate.ID); err != nil {
			logger.Error(err, "failed to remove duplicate webhook, retrying on the next discovery", "repo", project, "hookID", duplicate.ID)
			continue
		}
		logger.Info("removed duplicate webhook", "repo", project, "hookID", duplicate.ID)
	}
	return nil
}

// removeWebhook deletes the operator's hooks from the project, duplicates
// included, and returns what failed. A project the platform no longer finds
// has no hooks left to remove.
func removeWebhook(ctx context.Context, logger logr.Logger, client gitProviderClients.GitProviderClient, webhookURL, project string) error {
	ours, err := operatorHooks(ctx, client, webhookURL, project)
	if gitProviderClients.IsNotFound(err) {
		logger.Info("repo not found, no webhook left to remove", "repo", project)
		return nil
	}
	if err != nil {
		return err
	}

	var errs []error
	for _, hook := range ours {
		if err := client.DeleteRepoWebhook(ctx, project, hook.ID); err != nil {
			errs = append(errs, fmt.Errorf("deleting webhook %s: %w", hook.ID, err))
			continue
		}
		logger.Info("removed webhook from repo", "repo", project, "hookID", hook.ID)
	}
	return errors.Join(errs...)
}
