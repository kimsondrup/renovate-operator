package controllers

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/gitlabTokens"
	crdManager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/renovate"
	"renovate-operator/internal/types"
	"renovate-operator/metricStore"
	"renovate-operator/scheduler"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/client_golang/prometheus"
)

// A job that is suspended after it was scheduled must lose its cron entry, or the
// schedule registered earlier keeps firing.
func TestReconcileRemovesScheduleWhileSuspended(t *testing.T) {
	job := gateJob("")
	job.Spec.Suspend = new(true)
	r, mgr, sched := gateReconciler(t, job, "api.github.com")

	reconcileOnce(t, r)

	if sched.addCalled {
		t.Error("a suspended job must not be scheduled")
	}
	if len(sched.removedNames) != 1 || sched.removedNames[0] != "test-default" {
		t.Errorf("expected [test-default] to be removed, got %v", sched.removedNames)
	}
	// Suspending is not a policy matter: the job stays accepted.
	if len(mgr.acceptedCalls) != 1 || !mgr.acceptedCalls[0].accepted {
		t.Errorf("expected Accepted=True to be recorded, got %+v", mgr.acceptedCalls)
	}
}

func TestReconcileSchedulesAgainOnceResumed(t *testing.T) {
	job := gateJob("")
	job.Spec.Suspend = new(true)
	r, _, sched := gateReconciler(t, job, "api.github.com")

	reconcileOnce(t, r)
	if sched.addCalled {
		t.Fatal("a suspended job must not be scheduled")
	}

	job.Spec.Suspend = nil
	reconcileOnce(t, r)

	if !sched.addCalled {
		t.Fatal("expected the schedule to come back once the job is resumed")
	}
	if sched.addedExpr != job.Spec.Schedule {
		t.Errorf("expected schedule %q, got %q", job.Spec.Schedule, sched.addedExpr)
	}
}

// discoveryCannotStart are the errors of a discovery that cannot start yet,
// by why it cannot.
var discoveryCannotStart = map[string]error{
	"suspended":           renovate.ErrRenovateJobSuspended,
	"no GitLab token yet": fmt.Errorf("%w: its CredentialsReady condition is not True", gitlabTokens.ErrNotReady),
}

// Fails if a discovery trigger that comes while discovery cannot start, as
// while the job is suspended or cannot get its GitLab token, is dropped or
// logged as an error, or holds up the triggers that only queue projects: it
// must wait until the job is resumed or can get its token.
func TestHandleAnnotationTriggers_DiscoveryHeldWhileItCannotStart(t *testing.T) {
	for name, cannotStart := range discoveryCannotStart {
		t.Run(name, func(t *testing.T) {
			projects := []crdManager.RenovateProjectStatus{
				{Name: "org/a", Status: api.JobStatusCompleted},
				{Name: "org/b", Status: api.JobStatusRunning},
			}
			var scheduled []string
			mgr := &fakeManager{
				updateProjectStatusBatchedFn: func(_ context.Context, fn func(crdManager.RenovateProjectStatus) bool, _ crdManager.RenovateJobIdentifier, status *types.RenovateStatusUpdate) error {
					for _, p := range projects {
						if fn(p) {
							scheduled = append(scheduled, p.Name)
						}
					}
					return nil
				},
			}
			disc := &fakeDiscovery{
				createDiscoveryJobFn: func(ctx context.Context, job api.RenovateJob) (string, error) {
					return "", cannotStart
				},
			}

			renovateJob := makeRenovateJob("test", "default", map[string]string{
				api.TriggerDiscoveryAnnotationKey:   "true",
				api.TriggerScheduleAllAnnotationKey: "true",
			})
			reconciler := &RenovateJobReconciler{
				Discovery: disc,
				Manager:   mgr,
				K8sClient: buildFakeK8sClient(t, renovateJob),
			}

			var logged []string
			logger := funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{Verbosity: 1})

			reconciler.handleAnnotationTriggers(context.Background(), logger, renovateJob, renovateJob)

			// Holding the trigger is the expected outcome, not a failure to report.
			for _, line := range logged {
				if strings.Contains(line, `"error"=`) {
					t.Errorf("expected no error to be logged, got %s", line)
				}
			}
			if len(scheduled) != 1 || scheduled[0] != "org/a" {
				t.Errorf("expected org/a to be queued, got %v", scheduled)
			}
			if d := cmp.Diff(map[string]string{api.TriggerDiscoveryAnnotationKey: "true"}, renovateJob.Annotations); d != "" {
				t.Errorf("annotations, the discovery trigger kept and schedule-all removed (-want +got):\n%s", d)
			}
		})
	}
}

// The gate reads the effective spec, so a template that suspends its jobs works
// without touching them.
func TestReconcileRemovesScheduleOfAJobSuspendedByItsTemplate(t *testing.T) {
	job := gateJob("")
	r, _, sched := gateReconciler(t, job, "api.github.com")
	r.Manager.(*fakeManager).resolveEffectiveFn = func(_ context.Context, raw *api.RenovateJob) (*api.RenovateJob, error) {
		effective := raw.DeepCopy()
		effective.Spec.Suspend = new(true)
		return effective, nil
	}

	reconcileOnce(t, r)

	if sched.addCalled {
		t.Error("a job suspended by its template must not be scheduled")
	}
	if len(sched.removedNames) != 1 || sched.removedNames[0] != "test-default" {
		t.Errorf("expected [test-default] to be removed, got %v", sched.removedNames)
	}
	if job.Spec.Suspend != nil {
		t.Errorf("the raw job must stay untouched, got suspend=%v", *job.Spec.Suspend)
	}
}

// Fails if a tick that was already due when discovery could no longer start,
// as when the job got suspended or cannot get its GitLab token, returns
// anything but scheduler.ErrSkipped: the scheduler would count it as a success
// or an error.
func TestScheduledRunThatCannotStartIsSkipped(t *testing.T) {
	for name, cannotStart := range discoveryCannotStart {
		t.Run(name, func(t *testing.T) {
			mgr := &fakeManager{}
			mgr.getFn = func(ctx context.Context, name, namespace string) (*api.RenovateJob, error) {
				return &api.RenovateJob{Name: name, Namespace: namespace}, nil
			}
			disc := &fakeDiscovery{
				createDiscoveryJobFn: func(ctx context.Context, job api.RenovateJob) (string, error) {
					return "", cannotStart
				},
			}
			sched := &fakeScheduler{}
			reconciler := &RenovateJobReconciler{Manager: mgr, Scheduler: sched, Discovery: disc}
			renovateJob := &api.RenovateJob{Name: "test", Namespace: "default", Spec: api.RenovateJobSpec{Schedule: "*/1 * * * *"}}

			createScheduler(logr.Discard(), renovateJob, reconciler)

			if err := sched.storedFn(); !errors.Is(err, scheduler.ErrSkipped) {
				t.Errorf("expected scheduler.ErrSkipped, got %v", err)
			}
		})
	}
}

// A dangling templateRef leaves the suspended state unknown: the job must stop
// reporting one rather than keep a stale value or claim it runs.
func TestReconcileDropsSuspendedSeriesWhileTheTemplateIsMissing(t *testing.T) {
	reg := prometheus.NewRegistry()
	metricStore.Register(reg)

	job := gateJob("")
	job.Spec.Suspend = new(true)
	r, mgr, _ := gateReconciler(t, job, "api.github.com")

	reconcileOnce(t, r)
	if value, ok := suspendedSeries(t, reg, "default", "test"); !ok || value != 1 {
		t.Fatalf("expected suspended=1 while the job resolves, got %v (present: %v)", value, ok)
	}

	mgr.resolveEffectiveFn = func(_ context.Context, _ *api.RenovateJob) (*api.RenovateJob, error) {
		return nil, fmt.Errorf("resolving RenovateJobTemplate %q: not found", "missing")
	}
	reconcileOnce(t, r)

	if value, ok := suspendedSeries(t, reg, "default", "test"); ok {
		t.Errorf("expected no suspended series while the template is missing, got %v", value)
	}
}

func suspendedSeries(t *testing.T, reg prometheus.Gatherer, namespace, job string) (float64, bool) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "renovate_operator_renovatejob_suspended" {
			continue
		}
		for _, m := range family.GetMetric() {
			labels := make(map[string]string, len(m.GetLabel()))
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["renovate_namespace"] == namespace && labels["renovate_job"] == job {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}
