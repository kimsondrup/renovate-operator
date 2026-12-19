package crdmanager

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/gitProviderClients"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// failingFactory fails to build a provider client, as when the platform token
// Secret cannot be read.
type failingFactory struct{ err error }

func (f failingFactory) NewClient(context.Context, *api.RenovateJob) (gitProviderClients.GitProviderClient, error) {
	return nil, f.err
}

func (f failingFactory) NewClientWithTokenRef(context.Context, *api.RenovateJob, *api.RenovateSecretKeyReference) (gitProviderClients.GitProviderClient, error) {
	return nil, f.err
}

var secretsResource = schema.GroupResource{Resource: "secrets"}

// errorText is err's message, or "<nil>".
func errorText(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

// A delete that fails can pass, so the cleanup reports the projects whose
// webhooks remain without giving up, and the finalizer retries. Returning nil,
// the finalizer would go and the webhooks would stay.
func TestCleanupReportsTheProjectsWhoseWebhooksRemain(t *testing.T) {
	provider := &recordingProvider{}
	mgr, _, jobID := webhookLockManager(t, provider, provider, map[string]string{"org/a": "", "org/b": ""})
	provider.deleteErr = map[string]error{
		"org/a": fmt.Errorf("deleting webhook: %w", &gitProviderClients.StatusError{StatusCode: 500, Body: "oops"}),
	}

	err := mgr.CleanupWebhooks(context.Background(), jobID)

	if got, want := errorText(err), "org/a: deleting webhook org/a: deleting webhook: unexpected status 500: oops"; got != want {
		t.Errorf("err = %s, want %s", got, want)
	}
	if errors.Is(err, ErrWebhookCleanupAbandoned) {
		t.Error("a failed delete can pass, but the cleanup gave up")
	}
	if want := []string{"org/b"}; !slices.Equal(provider.deleted, want) {
		t.Errorf("deleted = %v, want %v", provider.deleted, want)
	}
}

// Without its platform token Secret the cleanup can never reach the platform,
// so it gives up without trying. A Secret deleted alongside the job, as in a
// namespace teardown, would otherwise hold the teardown for good.
func TestCleanupGivesUpWhenThePlatformTokenIsGone(t *testing.T) {
	provider := &recordingProvider{}
	mgr, _, jobID := webhookLockManager(t, provider, provider, map[string]string{"org/a": ""})
	mgr.gitProviderClientFactory = failingFactory{err: fmt.Errorf("failed to get secret platform: %w", apierrors.NewNotFound(secretsResource, "platform"))}

	err := mgr.CleanupWebhooks(context.Background(), jobID)

	want := `the webhooks cannot be removed: failed to create git provider client: failed to get secret platform: secrets "platform" not found`
	if got := errorText(err); got != want {
		t.Errorf("err = %s, want %s", got, want)
	}
	if !errors.Is(err, ErrWebhookCleanupAbandoned) {
		t.Error("the cleanup kept retrying without a platform token")
	}
	if len(provider.listed) != 0 || len(provider.deleted) != 0 {
		t.Errorf("platform calls: listed=%v deleted=%v", provider.listed, provider.deleted)
	}
}

// A Kubernetes API failure other than NotFound can pass, so the cleanup
// reports it without giving up. A failed project listing used to count as no
// projects, which dropped the finalizer and left every webhook behind.
func TestCleanupRetriesWhenKubernetesFails(t *testing.T) {
	unavailable := apierrors.NewServiceUnavailable("etcd is busy")
	for _, tc := range []struct {
		name  string
		setup func(mgr *renovateJobManager)
		want  string
	}{
		{
			name: "loading the job",
			setup: func(mgr *renovateJobManager) {
				mgr.client = interceptor.NewClient(mgr.client.(client.WithWatch), interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*api.RenovateJob); ok {
							return unavailable
						}
						return c.Get(ctx, key, obj, opts...)
					},
				})
			},
			want: "failed to load renovate job: etcd is busy",
		},
		{
			name: "listing the job's projects",
			setup: func(mgr *renovateJobManager) {
				mgr.client = interceptor.NewClient(mgr.client.(client.WithWatch), interceptor.Funcs{
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if _, ok := list.(*api.RenovateProjectList); ok {
							return unavailable
						}
						return c.List(ctx, list, opts...)
					},
				})
			},
			want: "failed to list RenovateProjects of the job: etcd is busy",
		},
		{
			name: "reading the platform token",
			setup: func(mgr *renovateJobManager) {
				mgr.gitProviderClientFactory = failingFactory{err: fmt.Errorf("failed to get secret platform: %w", unavailable)}
			},
			want: "failed to create git provider client: failed to get secret platform: etcd is busy",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := &recordingProvider{}
			mgr, _, jobID := webhookLockManager(t, provider, provider, map[string]string{"org/a": ""})
			tc.setup(mgr)

			err := mgr.CleanupWebhooks(context.Background(), jobID)

			if got := errorText(err); got != tc.want {
				t.Errorf("err = %s, want %s", got, tc.want)
			}
			if errors.Is(err, ErrWebhookCleanupAbandoned) {
				t.Error("a Kubernetes API failure can pass, but the cleanup gave up")
			}
		})
	}
}
