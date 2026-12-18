package gitlabProvider

import (
	"context"
	"fmt"
	api "renovate-operator/api/v1alpha1"
	"renovate-operator/gitProviderClients"
	"slices"
	"strconv"

	gitlab "gitlab.com/gitlab-org/api/client-go/v3"
)

// GitLabClient implements GitProviderClient for the GitLab API.
type GitLabClient struct {
	client *gitlab.Client
	// pushEvents is whether operator-managed hooks subscribe to push events.
	pushEvents bool
}

// New returns a GitLabClient that calls GitLab through client, built with
// gitlabClient.New. triggerEvents are the job's effective webhook trigger
// events: operator-managed hooks subscribe to push events only when they
// include push.
func New(client *gitlab.Client, triggerEvents api.WebhookTriggerEvents) *GitLabClient {
	return &GitLabClient{
		client:     client,
		pushEvents: slices.Contains(triggerEvents.Push, api.PushDefaultBranch),
	}
}

func (c *GitLabClient) GetRepositoryInfo(ctx context.Context, project string) (gitProviderClients.RepositoryInfo, error) {
	proj, _, err := c.client.Projects.GetProject(project, nil, gitlab.WithContext(ctx))
	if err != nil {
		return gitProviderClients.RepositoryInfo{}, fmt.Errorf("reading project: %w", err)
	}
	return gitProviderClients.RepositoryInfo{
		Fork: proj.ForkedFromProject != nil,
		// GitLab sends the deletion date in both fields; marked_for_deletion_at
		// is the deprecated name.
		PendingDeletion: proj.MarkedForDeletionAt != nil || proj.MarkedForDeletionOn != nil, //nolint:staticcheck // deprecated field read on purpose
	}, nil
}

func (c *GitLabClient) toWebhook(h *gitlab.ProjectHook) gitProviderClients.Webhook {
	return gitProviderClients.Webhook{
		ID:  strconv.FormatInt(h.ID, 10),
		URL: h.URL,
		// GitLab hooks have no enabled/disabled state — existing means active.
		Active: true,
		// Operator-managed hooks subscribe to exactly issue + merge request
		// events (the Renovate checkbox and merge triggers), plus push
		// events when the job triggers on them.
		EventsUpToDate: h.IssuesEvents && h.MergeRequestsEvents &&
			h.PushEvents == c.pushEvents && !h.NoteEvents && !h.TagPushEvents,
	}
}

func (c *GitLabClient) ListRepoWebhooks(ctx context.Context, project string) ([]gitProviderClients.Webhook, error) {
	var webhooks []gitProviderClients.Webhook
	opt := &gitlab.ListProjectHooksOptions{ListOptions: gitlab.ListOptions{PerPage: 100}}
	for hook, err := range gitlab.Scan2(func(page gitlab.PaginationOptionFunc) ([]*gitlab.ProjectHook, *gitlab.Response, error) {
		return c.client.Projects.ListProjectHooks(project, opt, gitlab.WithContext(ctx), page)
	}) {
		if err != nil {
			return nil, fmt.Errorf("listing webhooks: %w", err)
		}
		webhooks = append(webhooks, c.toWebhook(hook))
	}
	return webhooks, nil
}

// hookOptions are the settings of an operator-managed hook: the events used
// by the Renovate checkbox and merge triggers, plus push when the job
// triggers on it. The other events are sent as false too: GitLab subscribes
// a new hook to push events when push_events is left out, and an update
// leaves an event that is left out as it is. GitLab sends the token back in
// the X-Gitlab-Token header; an empty token is left out, so an update keeps
// the hook's token instead of clearing it.
func (c *GitLabClient) hookOptions(opts gitProviderClients.CreateWebhookOptions) gitlab.AddProjectHookOptions {
	hook := gitlab.AddProjectHookOptions{
		URL:                 new(opts.URL),
		IssuesEvents:        new(true),
		MergeRequestsEvents: new(true),
		PushEvents:          new(c.pushEvents),
		NoteEvents:          new(false),
		TagPushEvents:       new(false),
	}
	if opts.AuthToken != "" {
		hook.Token = new(opts.AuthToken)
	}
	return hook
}

func (c *GitLabClient) CreateRepoWebhook(ctx context.Context, project string, opts gitProviderClients.CreateWebhookOptions) (*gitProviderClients.Webhook, error) {
	hookOpts := c.hookOptions(opts)
	hook, _, err := c.client.Projects.AddProjectHook(project, &hookOpts, gitlab.WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("creating webhook: %w", err)
	}
	result := c.toWebhook(hook)
	return &result, nil
}

func (c *GitLabClient) UpdateRepoWebhook(ctx context.Context, project string, hookID string, opts gitProviderClients.CreateWebhookOptions) (*gitProviderClients.Webhook, error) {
	id, err := strconv.ParseInt(hookID, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("updating webhook: invalid hook ID: %w", err)
	}
	// The edit options have the same fields as the add options, so a change
	// to either in client-go breaks this conversion at compile time.
	hookOpts := gitlab.EditProjectHookOptions(c.hookOptions(opts))
	hook, _, err := c.client.Projects.EditProjectHook(project, id, &hookOpts, gitlab.WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("updating webhook: %w", err)
	}
	result := c.toWebhook(hook)
	return &result, nil
}

func (c *GitLabClient) DeleteRepoWebhook(ctx context.Context, project string, hookID string) error {
	id, err := strconv.ParseInt(hookID, 10, 64)
	if err != nil {
		return fmt.Errorf("deleting webhook: invalid hook ID: %w", err)
	}
	if _, err := c.client.Projects.DeleteProjectHook(project, id, gitlab.WithContext(ctx)); err != nil {
		return fmt.Errorf("deleting webhook: %w", err)
	}
	return nil
}
