package crdmanager

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/gitProviderClients"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// rendezvousProvider lets two operations that overlap on a project both list
// its hooks before either creates one: it holds a listing until the next
// listing of that project starts, or for 300ms, and answers each with the hooks
// as they were when it started. It keeps the hooks it creates.
type rendezvousProvider struct {
	recordingProvider
	listing map[string]chan struct{}
}

func (p *rendezvousProvider) ListRepoWebhooks(_ context.Context, project string) ([]gitProviderClients.Webhook, error) {
	p.mu.Lock()
	p.listed = append(p.listed, project)
	hooks := slices.Clone(p.hooks[project])
	first, waiting := p.listing[project]
	if waiting {
		close(first)
		delete(p.listing, project)
	} else {
		first = make(chan struct{})
		p.listing[project] = first
	}
	p.mu.Unlock()

	if !waiting {
		select {
		case <-first:
		case <-time.After(300 * time.Millisecond):
		}
	}
	return hooks, nil
}

func (p *rendezvousProvider) CreateRepoWebhook(_ context.Context, project string, opts gitProviderClients.CreateWebhookOptions) (*gitProviderClients.Webhook, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.created = append(p.created, project)
	hook := gitProviderClients.Webhook{ID: fmt.Sprint(len(p.created)), URL: opts.URL, Active: true, EventsUpToDate: true}
	p.hooks[project] = append(p.hooks[project], hook)
	return &hook, nil
}

// gatedProvider holds every hook listing until release is closed, and closes
// listing when the first one starts.
type gatedProvider struct {
	recordingProvider
	listing chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *gatedProvider) ListRepoWebhooks(ctx context.Context, project string) ([]gitProviderClients.Webhook, error) {
	p.once.Do(func() { close(p.listing) })
	<-p.release
	return p.recordingProvider.ListRepoWebhooks(ctx, project)
}

// webhookLockManager is refreshManager with the job stored, so SyncWebhooks
// and CleanupWebhooks can load it, and with provider answering the platform
// calls.
func webhookLockManager(t *testing.T, recorder *recordingProvider, provider gitProviderClients.GitProviderClient, projects map[string]string) (*renovateJobManager, *api.RenovateJob, RenovateJobIdentifier) {
	t.Helper()
	mgr, job, _ := refreshManager(t, recorder, projects)
	mgr.gitProviderClientFactory = stubFactory{provider: provider}
	if err := mgr.client.Create(context.Background(), job); err != nil {
		t.Fatalf("failed to create job: %v", err)
	}
	return mgr, job, RenovateJobIdentifier{Name: job.Name, Namespace: job.Namespace}
}

// stillRunning fails the test if done delivers within 100ms: the call should
// be waiting for the lock the test holds.
func stillRunning(t *testing.T, done <-chan error, lock *sync.Mutex) {
	t.Helper()
	select {
	case err := <-done:
		lock.Unlock()
		t.Fatalf("returned while another operation of the job ran, err: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
}

// skipped fails the test unless done delivers ErrWebhookOperationRunning
// within 2s. On failure it releases lock, which the test holds.
func skipped(t *testing.T, done <-chan error, lock *sync.Mutex) {
	t.Helper()
	select {
	case err := <-done:
		if !errors.Is(err, ErrWebhookOperationRunning) {
			lock.Unlock()
			t.Fatalf("err = %v, want %v", err, ErrWebhookOperationRunning)
		}
	case <-time.After(2 * time.Second):
		lock.Unlock()
		t.Fatal("waited for the lock instead of skipping")
	}
}

// finished waits for done and fails the test on an error or after 2s.
func finished(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("did not finish")
	}
}

// unlocked fails the test if the job's lock is still held once its operations
// have returned: every later push and cleanup would skip, and every later
// discovery would wait.
func unlocked(t *testing.T, mgr *renovateJobManager, jobID RenovateJobIdentifier) {
	t.Helper()
	lock := mgr.webhookLock(jobID)
	if !lock.TryLock() {
		t.Error("the job's webhook lock is still held")
		return
	}
	lock.Unlock()
}

type webhookOperation struct {
	name string
	run  func(*renovateJobManager, *api.RenovateJob, RenovateJobIdentifier) error
}

// webhookOperations runs each of a job's three webhook operations.
var webhookOperations = []webhookOperation{
	{"discovery", func(mgr *renovateJobManager, _ *api.RenovateJob, jobID RenovateJobIdentifier) error {
		return mgr.SyncWebhooks(context.Background(), jobID, nil)
	}},
	{"auth-token push", func(mgr *renovateJobManager, job *api.RenovateJob, _ RenovateJobIdentifier) error {
		return mgr.RefreshWebhookAuth(context.Background(), job)
	}},
	{"deletion cleanup", func(mgr *renovateJobManager, _ *api.RenovateJob, jobID RenovateJobIdentifier) error {
		return mgr.CleanupWebhooks(context.Background(), jobID)
	}},
}

// Without the job's lock, a discovery and an auth-token push that overlap both
// create a hook on a project that has none (timeline at webhookLock).
// rendezvousProvider makes them overlap.
func TestOverlappingWebhookOperationsOfOneJobCreateOneHook(t *testing.T) {
	provider := &rendezvousProvider{listing: map[string]chan struct{}{}}
	mgr, job, jobID := webhookLockManager(t, &provider.recordingProvider, provider, map[string]string{"org/a": ""})
	delete(provider.hooks, "org/a")

	syncDone, pushDone := make(chan error, 1), make(chan error, 1)
	go func() { syncDone <- mgr.SyncWebhooks(context.Background(), jobID, nil) }()
	go func() { pushDone <- mgr.RefreshWebhookAuth(context.Background(), job) }()
	finished(t, syncDone)
	select {
	case err := <-pushDone:
		if err != nil && !errors.Is(err, ErrWebhookOperationRunning) {
			t.Fatalf("auth-token push: unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("auth-token push did not finish")
	}

	if want := []string{"org/a"}; !slices.Equal(provider.created, want) {
		t.Errorf("created = %v, want %v", provider.created, want)
	}
	unlocked(t, mgr, jobID)
}

// Each operation holds the job's lock for as long as it works on hooks. One
// that let go early could run alongside another and create a second hook.
func TestWebhookOperationsHoldTheJobLockWhileTheyWork(t *testing.T) {
	for _, op := range webhookOperations {
		t.Run(op.name, func(t *testing.T) {
			provider := &gatedProvider{listing: make(chan struct{}), release: make(chan struct{})}
			mgr, job, jobID := webhookLockManager(t, &provider.recordingProvider, provider, map[string]string{"org/a": ""})

			done := make(chan error, 1)
			go func() { done <- op.run(mgr, job, jobID) }()
			select {
			case <-provider.listing:
			case <-time.After(2 * time.Second):
				close(provider.release)
				t.Fatal("never listed the project's hooks")
			}
			lock := mgr.webhookLock(jobID)
			free := lock.TryLock()
			if free {
				lock.Unlock()
			}
			close(provider.release)
			finished(t, done)

			if free {
				t.Error("the job's lock was free while the operation worked on hooks")
			}
			unlocked(t, mgr, jobID)
		})
	}
}

// Each operation lists the job's projects, and discovery and the cleanup
// load the job, only once it holds the job's lock. One that read them first,
// then waited or ran after another operation, would act on what that operation
// changed: a discovery that waited for the cleanup would recreate the hooks it
// had just removed. Recording the auth Secret version on a project, or
// clearing it, writes no hooks and stays outside the lock, so a waiting
// discovery is not held up by one write per project.
func TestWebhookOperationsReadAndWriteOnTheRightSideOfTheJobLock(t *testing.T) {
	want := map[string][]string{
		"discovery":        {"job loaded under the lock", "projects listed under the lock"},
		"auth-token push":  {"projects listed under the lock", "project written without the lock"},
		"auth-token clear": {"projects listed without the lock", "project written without the lock"},
		"deletion cleanup": {"job loaded under the lock", "projects listed under the lock"},
	}
	authClear := webhookOperation{"auth-token clear", func(mgr *renovateJobManager, job *api.RenovateJob, _ RenovateJobIdentifier) error {
		job = job.DeepCopy()
		job.Spec.Webhook.Authentication.Enabled = false
		return mgr.RefreshWebhookAuth(context.Background(), job)
	}}
	for _, op := range append(slices.Clone(webhookOperations), authClear) {
		t.Run(op.name, func(t *testing.T) {
			provider := &recordingProvider{}
			// The project records an outdated version: the push replaces it, the clear removes it.
			mgr, job, jobID := webhookLockManager(t, provider, provider, map[string]string{"org/a": "uid-1/old"})
			lock := mgr.webhookLock(jobID)
			var calls []string
			call := func(what string) {
				if lock.TryLock() {
					lock.Unlock()
					calls = append(calls, what+" without the lock")
					return
				}
				calls = append(calls, what+" under the lock")
			}
			mgr.client = interceptor.NewClient(mgr.client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*api.RenovateJob); ok {
						call("job loaded")
					}
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*api.RenovateProjectList); ok {
						call("projects listed")
					}
					return c.List(ctx, list, opts...)
				},
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if _, ok := obj.(*api.RenovateProject); ok {
						call("project written")
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			})

			if err := op.run(mgr, job, jobID); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !slices.Equal(calls, want[op.name]) {
				t.Errorf("calls = %q, want %q", calls, want[op.name])
			}
		})
	}
}

// Without TryLock the push would wait for the lock (see
// ErrWebhookOperationRunning). It must return at once, touch nothing, and push
// on the next call.
func TestWebhookAuthPushSkipsWhileAnotherOperationRuns(t *testing.T) {
	provider := &recordingProvider{}
	mgr, job, jobID := webhookLockManager(t, provider, provider, map[string]string{"org/a": ""})
	lock := mgr.webhookLock(jobID)
	lock.Lock()

	done := make(chan error, 1)
	go func() { done <- mgr.RefreshWebhookAuth(context.Background(), job) }()
	skipped(t, done, lock)
	if len(provider.listed) != 0 || len(provider.updated) != 0 {
		t.Errorf("platform calls while skipped: listed=%v updated=%v", provider.listed, provider.updated)
	}
	if got, want := recordedVersions(t, mgr), map[string]string{"org/a": ""}; !maps.Equal(got, want) {
		t.Errorf("recorded versions = %v, want %v", got, want)
	}

	lock.Unlock()
	if err := mgr.RefreshWebhookAuth(context.Background(), job); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := []string{"org/a"}; !slices.Equal(provider.updated, want) {
		t.Errorf("updated = %v, want %v", provider.updated, want)
	}
	unlocked(t, mgr, jobID)
}

// Discovery carries the projects it removed, which no later run is told. If it
// skipped while another operation of the job runs, as the auth-token push does,
// their hooks would stay on the platform.
func TestDiscoveryWaitsForARunningOperation(t *testing.T) {
	provider := &recordingProvider{}
	mgr, _, jobID := webhookLockManager(t, provider, provider, map[string]string{"org/a": ""})
	provider.hooks["org/gone"] = []gitProviderClients.Webhook{{ID: "gone", URL: refreshDeliveryURL, Active: true, EventsUpToDate: true}}
	lock := mgr.webhookLock(jobID)
	lock.Lock()

	done := make(chan error, 1)
	go func() { done <- mgr.SyncWebhooks(context.Background(), jobID, []string{"org/gone"}) }()
	stillRunning(t, done, lock)
	lock.Unlock()
	finished(t, done)

	if want := []string{"org/gone"}; !slices.Equal(provider.deleted, want) {
		t.Errorf("deleted = %v, want %v", provider.deleted, want)
	}
	unlocked(t, mgr, jobID)
}

// Each job has its own lock, so an operation of one job does not make another
// job's auth-token push skip, whether the jobs share a namespace or a name.
func TestWebhookLockIsPerJob(t *testing.T) {
	provider := &recordingProvider{}
	mgr, job, jobID := webhookLockManager(t, provider, provider, nil)
	otherNamespaceSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "webhook-auth",
			Namespace: "other",
			Labels:    map[string]string{api.LabelAllowRef: "true"},
		},
		Data: map[string][]byte{"token": []byte("s3cret")},
	}
	if err := mgr.client.Create(context.Background(), otherNamespaceSecret); err != nil {
		t.Fatalf("failed to create secret: %v", err)
	}
	lock := mgr.webhookLock(jobID)
	lock.Lock()
	defer lock.Unlock()

	for _, other := range []RenovateJobIdentifier{
		{Name: "k", Namespace: job.Namespace},
		{Name: job.Name, Namespace: "other"},
	} {
		otherJob := job.DeepCopy()
		otherJob.Name, otherJob.Namespace = other.Name, other.Namespace
		if err := mgr.RefreshWebhookAuth(context.Background(), otherJob); err != nil {
			t.Errorf("push of %s/%s: unexpected error: %v", other.Namespace, other.Name, err)
		}
	}
}

// A discovery that waited for the deletion cleanup loads the job only once it
// holds the lock, so it sees the job is being deleted and creates no hooks:
// loading it first, it would recreate the hooks the cleanup had just removed,
// and nothing would remove them again. It still removes the hooks of the
// projects it dropped, which nothing else would.
func TestDiscoveryThatWaitedForDeletionCreatesNoHooks(t *testing.T) {
	provider := &recordingProvider{}
	mgr, job, jobID := webhookLockManager(t, provider, provider, map[string]string{"org/a": ""})
	delete(provider.hooks, "org/a")
	provider.hooks["org/gone"] = []gitProviderClients.Webhook{{ID: "gone", URL: refreshDeliveryURL, Active: true, EventsUpToDate: true}}
	job.Finalizers = []string{api.FinalizerWebhookCleanup}
	if err := mgr.client.Update(context.Background(), job); err != nil {
		t.Fatalf("failed to add finalizer: %v", err)
	}
	lock := mgr.webhookLock(jobID)
	lock.Lock()

	done := make(chan error, 1)
	go func() { done <- mgr.SyncWebhooks(context.Background(), jobID, []string{"org/gone"}) }()
	stillRunning(t, done, lock)
	if err := mgr.client.Delete(context.Background(), job); err != nil {
		lock.Unlock()
		t.Fatalf("failed to delete job: %v", err)
	}
	lock.Unlock()
	finished(t, done)

	if len(provider.created) != 0 {
		t.Errorf("created = %v, want none", provider.created)
	}
	if want := []string{"org/gone"}; !slices.Equal(provider.deleted, want) {
		t.Errorf("deleted = %v, want %v", provider.deleted, want)
	}
}

// Without TryLock the cleanup would wait for the lock (see
// ErrWebhookOperationRunning). It must return at once and touch nothing; a
// later call removes the hooks.
func TestCleanupSkipsWhileAnotherOperationRuns(t *testing.T) {
	provider := &recordingProvider{}
	mgr, _, jobID := webhookLockManager(t, provider, provider, map[string]string{"org/a": ""})
	lock := mgr.webhookLock(jobID)
	lock.Lock()

	done := make(chan error, 1)
	go func() { done <- mgr.CleanupWebhooks(context.Background(), jobID) }()
	skipped(t, done, lock)
	if len(provider.listed) != 0 || len(provider.deleted) != 0 {
		t.Errorf("platform calls while skipped: listed=%v deleted=%v", provider.listed, provider.deleted)
	}

	lock.Unlock()
	if err := mgr.CleanupWebhooks(context.Background(), jobID); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := []string{"org/a"}; !slices.Equal(provider.deleted, want) {
		t.Errorf("deleted = %v, want %v", provider.deleted, want)
	}
	unlocked(t, mgr, jobID)
}
