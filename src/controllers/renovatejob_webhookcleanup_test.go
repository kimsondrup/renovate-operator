package controllers

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	api "renovate-operator/api/v1alpha1"
	crdManager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/policy"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	crclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// cleanupReconcile is what one reconcile of a RenovateJob with the webhook
// cleanup finalizer did.
type cleanupReconcile struct {
	result    ctrl.Result
	stored    *api.RenovateJob // nil once deleted
	events    []string
	cleanups  int
	scheduled bool
}

func (c cleanupReconcile) keptFinalizer() bool {
	return c.stored != nil && controllerutil.ContainsFinalizer(c.stored, api.FinalizerWebhookCleanup)
}

// deleting marks the job as being deleted.
func deleting(job *api.RenovateJob) {
	now := metav1.Now()
	job.DeletionTimestamp = &now
}

// reconcileWithCleanup reconciles a RenovateJob with webhook sync on and the
// webhook cleanup finalizer, after change edits it, with the webhook cleanup
// answering cleanupErr.
func reconcileWithCleanup(t *testing.T, change func(*api.RenovateJob), cleanupErr error) cleanupReconcile {
	t.Helper()
	job := syncEnabledJob("j", "default")
	job.Finalizers = []string{api.FinalizerWebhookCleanup}
	change(job)
	cl := buildFakeK8sClient(t, job)
	var got cleanupReconcile
	mgr := &fakeManager{
		getFn: func(ctx context.Context, name, namespace string) (*api.RenovateJob, error) {
			current := &api.RenovateJob{}
			if err := cl.Get(ctx, k8stypes.NamespacedName{Name: name, Namespace: namespace}, current); err != nil {
				return nil, err
			}
			return current, nil
		},
		cleanupWebhooksFn: func(context.Context, crdManager.RenovateJobIdentifier) error {
			got.cleanups++
			return cleanupErr
		},
	}
	recorder := events.NewFakeRecorder(10)
	scheduler := &fakeScheduler{}
	reconciler := &RenovateJobReconciler{Manager: mgr, Scheduler: scheduler, Discovery: &fakeDiscovery{}, K8sClient: cl, GithubApp: &fakeGithubAppToken{}, Policy: policy.Policy{Disabled: true}, Recorder: recorder}

	var err error
	if got.result, err = reconciler.Reconcile(context.Background(), ctrl.Request{Name: "j", Namespace: "default"}); err != nil {
		t.Fatalf("unexpected reconcile error: %v", err)
	}
	stored := &api.RenovateJob{}
	if err := cl.Get(context.Background(), k8stypes.NamespacedName{Name: "j", Namespace: "default"}, stored); err == nil {
		got.stored = stored
	}
	for len(recorder.Events) > 0 {
		got.events = append(got.events, <-recorder.Events)
	}
	got.scheduled = scheduler.addCalled
	return got
}

// A finalizer released while webhooks remain leaves them on the platform with
// nothing to remove them, so a cleanup that can still succeed keeps it and
// retries, with a Warning Event saying why the deletion waits.
func TestReconcileRetriesWebhookCleanupWhileWebhooksRemain(t *testing.T) {
	got := reconcileWithCleanup(t, deleting, errors.New("org/a: deleting webhook 7: unexpected status 403: forbidden"))

	if want := (ctrl.Result{RequeueAfter: 30 * time.Second}); got.result != want {
		t.Errorf("result = %+v, want %+v", got.result, want)
	}
	if !got.keptFinalizer() {
		t.Error("the webhook cleanup finalizer was released while webhooks remain")
	}
	want := []string{"Warning WebhookCleanupFailed Removing webhooks failed, retrying: org/a: deleting webhook 7: unexpected status 403: forbidden"}
	if !slices.Equal(got.events, want) {
		t.Errorf("events = %q, want %q", got.events, want)
	}
}

// A cleanup that can never succeed releases the finalizer, with a Warning
// Event naming the webhooks left behind. Kept, it would hold the deletion,
// and a namespace teardown with it, for good.
func TestReconcileReleasesWebhookFinalizerWhenCleanupIsAbandoned(t *testing.T) {
	cleanupErr := fmt.Errorf(`%w: failed to create git provider client: secrets "platform" not found`, crdManager.ErrWebhookCleanupAbandoned)

	got := reconcileWithCleanup(t, deleting, cleanupErr)

	if got.result != (ctrl.Result{}) {
		t.Errorf("result = %+v, want none", got.result)
	}
	if got.keptFinalizer() {
		t.Error("the webhook cleanup finalizer stayed although no retry can remove the webhooks")
	}
	want := []string{`Warning WebhookCleanupAbandoned Webhooks left on the platform: the webhooks cannot be removed: failed to create git provider client: secrets "platform" not found`}
	if !slices.Equal(got.events, want) {
		t.Errorf("events = %q, want %q", got.events, want)
	}
}

// events.k8s.io rejects a note over 1024 bytes, and the Event is lost. A
// cleanup failing on many projects has a longer error, so the note is cut, and
// between characters, so it stays valid UTF-8.
func TestReconcileCutsLongEventNotes(t *testing.T) {
	const prefix = "Removing webhooks failed, retrying: "
	for _, tc := range []struct {
		name, cleanupErr, want string
	}{
		{"ASCII", strings.Repeat("x", 2000), prefix + strings.Repeat("x", 1024-3-len(prefix)) + "..."},
		// The 1021st byte is the second of an "é", so the cut moves back one.
		{"multi-byte", strings.Repeat("é", 1000), prefix + strings.Repeat("é", (1024-3-len(prefix))/2) + "..."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := reconcileWithCleanup(t, deleting, errors.New(tc.cleanupErr))

			if len(got.events) != 1 {
				t.Fatalf("events = %q, want one", got.events)
			}
			if note := strings.TrimPrefix(got.events[0], "Warning WebhookCleanupFailed "); note != tc.want {
				t.Errorf("note has %d bytes (valid UTF-8: %t), want the %d of %q", len(note), utf8.ValidString(note), len(tc.want), tc.want)
			}
		})
	}
}

// Webhook sync creates webhooks only once discovery is scheduled. If adding
// the cleanup finalizer fails, the reconcile stops before that and retries:
// going on, it could create webhooks that deleting the job leaves behind.
func TestReconcileStopsWhenTheWebhookFinalizerCannotBeAdded(t *testing.T) {
	job := syncEnabledJob("with-sync", "default")
	cl := interceptor.NewClient(buildFakeK8sClient(t, job).(crclient.WithWatch), interceptor.Funcs{
		Update: func(context.Context, crclient.WithWatch, crclient.Object, ...crclient.UpdateOption) error {
			return errors.New("the API server is unavailable")
		},
	})
	mgr := &fakeManager{getFn: func(ctx context.Context, name, namespace string) (*api.RenovateJob, error) {
		current := &api.RenovateJob{}
		if err := cl.Get(ctx, k8stypes.NamespacedName{Name: name, Namespace: namespace}, current); err != nil {
			return nil, err
		}
		return current, nil
	}}
	scheduler := &fakeScheduler{}
	reconciler := &RenovateJobReconciler{Manager: mgr, Scheduler: scheduler, Discovery: &fakeDiscovery{}, K8sClient: cl, GithubApp: &fakeGithubAppToken{}, Policy: policy.Policy{Disabled: true}}

	_, err := reconciler.Reconcile(context.Background(), ctrl.Request{Name: "with-sync", Namespace: "default"})

	if want := "updating the webhook cleanup finalizer: the API server is unavailable"; err == nil || err.Error() != want {
		t.Errorf("err = %v, want %s", err, want)
	}
	if scheduler.addCalled {
		t.Error("discovery was scheduled without the webhook cleanup finalizer")
	}
}

// syncTurnedOff lists every way to turn webhook sync off.
var syncTurnedOff = []struct {
	name   string
	change func(*api.RenovateJob)
}{
	{"sync disabled", func(j *api.RenovateJob) { j.Spec.Webhook.Sync.Enabled = false }},
	{"webhook disabled", func(j *api.RenovateJob) { j.Spec.Webhook.Enabled = false }},
	{"sync block removed", func(j *api.RenovateJob) { j.Spec.Webhook.Sync = nil }},
	{"webhook block removed", func(j *api.RenovateJob) { j.Spec.Webhook = nil }},
}

// Once webhook sync is off, the finalizer comes off only after the webhooks
// are removed. Dropped first, deleting the job before the next discovery, or
// removing a block discovery then skips, would leave them on the platform.
func TestReconcileRemovesWebhooksBeforeDroppingTheFinalizerOnceSyncIsOff(t *testing.T) {
	for _, tc := range syncTurnedOff {
		t.Run(tc.name, func(t *testing.T) {
			got := reconcileWithCleanup(t, tc.change, nil)

			if got.cleanups != 1 {
				t.Errorf("the cleanup ran %d times, want once", got.cleanups)
			}
			if got.keptFinalizer() {
				t.Error("the finalizer stayed after the webhooks were removed")
			}
			if len(got.events) != 0 {
				t.Errorf("events = %q, want none", got.events)
			}
			if want := (ctrl.Result{RequeueAfter: time.Minute}); got.result != want || !got.scheduled {
				t.Errorf("result = %+v, scheduled = %t, want %+v and scheduled", got.result, got.scheduled, want)
			}
		})
	}
}

// Once webhook sync is off, a cleanup that fails keeps the finalizer, even
// one that could never succeed: on a live job the finalizer holds nothing up,
// and a missing Secret can be put back. The rest of the reconcile goes on.
func TestReconcileKeepsTheFinalizerWhileWebhooksRemainOnceSyncIsOff(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cleanupErr error
	}{
		{"a delete failed", errors.New("org/a: deleting webhook 7: unexpected status 403: forbidden")},
		{"no retry can succeed", fmt.Errorf(`%w: failed to create git provider client: secrets "platform" not found`, crdManager.ErrWebhookCleanupAbandoned)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := reconcileWithCleanup(t, syncTurnedOff[0].change, tc.cleanupErr)

			if !got.keptFinalizer() {
				t.Error("the finalizer was dropped while webhooks remain")
			}
			if want := []string{"Warning WebhookCleanupFailed Removing webhooks failed, retrying: " + tc.cleanupErr.Error()}; !slices.Equal(got.events, want) {
				t.Errorf("events = %q, want %q", got.events, want)
			}
			if want := (ctrl.Result{RequeueAfter: time.Minute}); got.result != want || !got.scheduled {
				t.Errorf("result = %+v, scheduled = %t, want %+v and scheduled", got.result, got.scheduled, want)
			}
		})
	}
}

// While another webhook operation of the job runs, the cleanup removes
// nothing, so the finalizer stays for a later reconcile, without an Event.
func TestReconcileKeepsTheFinalizerWhileAnotherOperationRunsOnceSyncIsOff(t *testing.T) {
	got := reconcileWithCleanup(t, syncTurnedOff[0].change, crdManager.ErrWebhookOperationRunning)

	if !got.keptFinalizer() {
		t.Error("the finalizer was dropped while another operation runs")
	}
	if len(got.events) != 0 {
		t.Errorf("events = %q, want none", got.events)
	}
}

// While webhook sync is on, the reconcile removes no webhooks.
func TestReconcileLeavesWebhooksWhileSyncIsOn(t *testing.T) {
	got := reconcileWithCleanup(t, func(*api.RenovateJob) {}, nil)

	if got.cleanups != 0 {
		t.Errorf("the cleanup ran %d times while sync is on", got.cleanups)
	}
	if !got.keptFinalizer() {
		t.Error("the finalizer was dropped while sync is on")
	}
}
