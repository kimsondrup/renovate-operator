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

// reconcileDeletion reconciles a RenovateJob being deleted, with the webhook
// cleanup answering cleanupErr, and returns the result, the job as stored
// afterwards (nil once deleted) and the Events recorded.
func reconcileDeletion(t *testing.T, cleanupErr error) (ctrl.Result, *api.RenovateJob, []string) {
	t.Helper()
	job := syncEnabledJob("deleting", "default")
	job.Finalizers = []string{api.FinalizerWebhookCleanup}
	now := metav1.Now()
	job.DeletionTimestamp = &now
	cl := buildFakeK8sClient(t, job)
	mgr := &fakeManager{
		getFn: func(ctx context.Context, name, namespace string) (*api.RenovateJob, error) {
			current := &api.RenovateJob{}
			if err := cl.Get(ctx, k8stypes.NamespacedName{Name: name, Namespace: namespace}, current); err != nil {
				return nil, err
			}
			return current, nil
		},
		cleanupWebhooksFn: func(context.Context, crdManager.RenovateJobIdentifier) error { return cleanupErr },
	}
	recorder := events.NewFakeRecorder(10)
	reconciler := &RenovateJobReconciler{Manager: mgr, Scheduler: &fakeScheduler{}, Discovery: &fakeDiscovery{}, K8sClient: cl, GithubApp: &fakeGithubAppToken{}, Recorder: recorder}

	result, err := reconciler.Reconcile(context.Background(), ctrl.Request{Name: "deleting", Namespace: "default"})
	if err != nil {
		t.Fatalf("unexpected reconcile error: %v", err)
	}

	var stored *api.RenovateJob
	current := &api.RenovateJob{}
	if err := cl.Get(context.Background(), k8stypes.NamespacedName{Name: "deleting", Namespace: "default"}, current); err == nil {
		stored = current
	}
	var recorded []string
	for len(recorder.Events) > 0 {
		recorded = append(recorded, <-recorder.Events)
	}
	return result, stored, recorded
}

// A finalizer released while webhooks remain leaves them on the platform with
// nothing to remove them, so a cleanup that can still succeed keeps it and
// retries, with a Warning Event saying why the deletion waits.
func TestReconcileRetriesWebhookCleanupWhileWebhooksRemain(t *testing.T) {
	result, stored, recorded := reconcileDeletion(t, errors.New("org/a: deleting webhook 7: unexpected status 403: forbidden"))

	if want := (ctrl.Result{RequeueAfter: 30 * time.Second}); result != want {
		t.Errorf("result = %+v, want %+v", result, want)
	}
	if stored == nil || !controllerutil.ContainsFinalizer(stored, api.FinalizerWebhookCleanup) {
		t.Error("the webhook cleanup finalizer was released while webhooks remain")
	}
	want := []string{"Warning WebhookCleanupFailed Removing webhooks failed, retrying: org/a: deleting webhook 7: unexpected status 403: forbidden"}
	if !slices.Equal(recorded, want) {
		t.Errorf("events = %q, want %q", recorded, want)
	}
}

// A cleanup that can never succeed releases the finalizer, with a Warning
// Event naming the webhooks left behind. Kept, it would hold the deletion,
// and a namespace teardown with it, for good.
func TestReconcileReleasesWebhookFinalizerWhenCleanupIsAbandoned(t *testing.T) {
	cleanupErr := fmt.Errorf(`%w: failed to create git provider client: secrets "platform" not found`, crdManager.ErrWebhookCleanupAbandoned)

	result, stored, recorded := reconcileDeletion(t, cleanupErr)

	if result != (ctrl.Result{}) {
		t.Errorf("result = %+v, want none", result)
	}
	if stored != nil && controllerutil.ContainsFinalizer(stored, api.FinalizerWebhookCleanup) {
		t.Error("the webhook cleanup finalizer stayed although no retry can remove the webhooks")
	}
	want := []string{`Warning WebhookCleanupAbandoned Webhooks left on the platform: the webhooks cannot be removed: failed to create git provider client: secrets "platform" not found`}
	if !slices.Equal(recorded, want) {
		t.Errorf("events = %q, want %q", recorded, want)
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
			_, _, recorded := reconcileDeletion(t, errors.New(tc.cleanupErr))

			if len(recorded) != 1 {
				t.Fatalf("events = %q, want one", recorded)
			}
			if note := strings.TrimPrefix(recorded[0], "Warning WebhookCleanupFailed "); note != tc.want {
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
