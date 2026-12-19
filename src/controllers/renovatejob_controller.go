package controllers

import (
	context "context"
	stderrors "errors"
	"fmt"
	api "renovate-operator/api/v1alpha1"
	"renovate-operator/github"
	"renovate-operator/internal/policy"
	"renovate-operator/internal/renovate"
	"renovate-operator/internal/telemetry"
	"renovate-operator/internal/types"
	"renovate-operator/metricStore"
	"renovate-operator/scheduler"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"

	"k8s.io/apimachinery/pkg/api/errors"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	crdManager "renovate-operator/internal/crdManager"
)

// templateRefIndexKey indexes RenovateJobs by the "<kind>/<name>" of their
// spec.templateRef, so a template change can be mapped back to its dependents.
const templateRefIndexKey = ".spec.templateRef"

var reconcilerTracer = otel.Tracer("renovate-operator/reconciler")

/*
Reconciler for RenovateJob resources
Watching for create/update/delete events and managing the schedules accordingly
*/
type RenovateJobReconciler struct {
	Discovery               renovate.DiscoveryAgent
	Manager                 crdManager.RenovateJobManager
	Scheduler               scheduler.Scheduler
	K8sClient               client.Client
	GithubApp               github.GithubAppToken
	Policy                  policy.Policy
	ClusterTemplatesEnabled bool
	// Recorder records Events on RenovateJobs; nil records none.
	Recorder events.EventRecorder
}

func (r *RenovateJobReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ctx, span := telemetry.StartSpan(ctx, reconcilerTracer, "RenovateJob.Reconcile",
		log.FromContext(ctx).WithName("renovatejob-controller"),
		trace.WithAttributes(
			semconv.K8SNamespaceName(req.Namespace),
			attribute.String("renovate_operator.renovatejob.name", req.Name),
		),
	)
	defer span.End()

	logger := log.FromContext(ctx)
	// Raw object: written back below (finalizers, annotations), so it must never
	// carry an inherited spec.
	renovateJob, err := r.Manager.GetRawRenovateJob(ctx, req.Name, req.Namespace)

	if err == nil {
		if !renovateJob.DeletionTimestamp.IsZero() {
			return r.handleDeletion(ctx, logger, renovateJob)
		}

		// Merge the template in once. Every derived action (scheduling, token, config
		// map, discovery) reads the effective spec; a dangling templateRef leaves
		// effectiveJob nil and is reported by acceptJob.
		effectiveJob, resolveErr := r.Manager.ResolveEffective(ctx, renovateJob)

		jobId := crdManager.RenovateJobIdentifier{Name: renovateJob.Name, Namespace: renovateJob.Namespace}
		if projects, projErr := r.Manager.GetProjectsForRenovateJob(ctx, jobId); projErr != nil {
			logger.Error(projErr, "failed to get projects for metric rehydration")
		} else {
			projectMap := make(map[string]api.RenovateProjectState, len(projects))
			for _, p := range projects {
				projectMap[p.Name] = p.RenovateProjectState
			}
			metricStore.RehydrateMetrics(renovateJob.Namespace, renovateJob.Name, projectMap)
		}
		// The effective value, so a job suspended through its template reports it too.
		// A dangling templateRef leaves it unknown, and no series beats a wrong one.
		if effectiveJob != nil {
			metricStore.SetRenovateJobSuspended(renovateJob.Namespace, renovateJob.Name, effectiveJob.Spec.GetSuspend())
		} else {
			metricStore.DeleteRenovateJobSuspended(renovateJob.Namespace, renovateJob.Name)
		}

		// Refuse immediately if the job references a cluster template that is disabled
		// on this operator instance (CLUSTER_TEMPLATES_ENABLED=false / ownNamespaceOnly).
		if !r.ClusterTemplatesEnabled && renovateJob.Spec.TemplateRef.IsCluster() {
			r.refuseJob(ctx, logger, jobId, policy.ReasonClusterTemplatesDisabled,
				"ClusterRenovateJobTemplate support is disabled on this operator; use a namespaced RenovateJobTemplate instead")
			return ctrl.Result{RequeueAfter: 1 * time.Minute}, nil
		}

		// Gate before anything is scheduled or created.
		if !r.acceptJob(ctx, logger, jobId, effectiveJob, resolveErr) {
			return ctrl.Result{RequeueAfter: 1 * time.Minute}, nil
		}

		// Before anything that can create webhooks: without the finalizer,
		// deleting the job would leave them behind.
		if err := r.ensureWebhookCleanupFinalizer(ctx, logger, renovateJob, effectiveJob); err != nil {
			return ctrl.Result{}, fmt.Errorf("updating the webhook cleanup finalizer: %w", err)
		}
		r.resetOrphanedRunning(ctx, renovateJob)
		if effectiveJob.Spec.GetSuspend() {
			// The first reconcile after resuming registers it again. The token and
			// config below stay current meanwhile, so the queue can start right away.
			r.Scheduler.RemoveSchedule(renovateJob.Namespace, renovateJob.Name)
		} else {
			createScheduler(logger, effectiveJob, r)
		}
		if err := r.GithubApp.EnsureToken(ctx, effectiveJob); err != nil {
			logger.Error(err, "failed to ensure github app token")
		}
		if err := renovate.EnsureRenovateConfigMap(ctx, r.K8sClient, effectiveJob); err != nil {
			logger.Error(err, "failed to ensure renovate config configmap")
		}
		r.handleAnnotationTriggers(ctx, logger, renovateJob, effectiveJob)
		// The webhook auth token is write-only on the platforms, so a rotated
		// Secret is pushed to the hooks here; each project records the Secret
		// version it last received, and failed projects are retried next time.
		if err := r.Manager.RefreshWebhookAuth(ctx, effectiveJob); stderrors.Is(err, crdManager.ErrWebhookOperationRunning) {
			logger.V(1).Info("another webhook operation of this job is running, skipping the webhook auth-token check")
		} else if err != nil {
			logger.Error(err, "failed to push the webhook auth token, retrying on the next reconcile")
		}
		span.SetStatus(codes.Ok, "")
		return ctrl.Result{RequeueAfter: 1 * time.Minute}, nil
	} else if errors.IsNotFound(err) {
		// renovatejob cannot be found -> delete the schedule
		// the github app token secret is owned by the RenovateJob and cleaned up by Kubernetes GC
		r.Scheduler.RemoveSchedule(req.Namespace, req.Name)
		metricStore.DeleteRenovateJobSuspended(req.Namespace, req.Name)
		span.SetStatus(codes.Ok, "")
		return ctrl.Result{RequeueAfter: 1 * time.Minute}, nil
	} else {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		logger.Error(err, "Failed to get RenovateJob")
		return ctrl.Result{RequeueAfter: 1 * time.Minute}, err
	}
}

// acceptJob validates the effective RenovateJob against the operator's policy and
// records the outcome as the Accepted condition. It returns false when the job must
// not run: a dangling templateRef, a required field still missing after the
// template is merged in, or a policy violation each fail the job closed.
func (r *RenovateJobReconciler) acceptJob(ctx context.Context, logger logr.Logger, jobID crdManager.RenovateJobIdentifier, effectiveJob *api.RenovateJob, resolveErr error) bool {
	if resolveErr != nil {
		return r.refuseJob(ctx, logger, jobID, policy.ReasonTemplateNotFound, resolveErr.Error())
	}

	if msg := missingRequiredSpecFields(effectiveJob.Spec); msg != "" {
		return r.refuseJob(ctx, logger, jobID, policy.ReasonIncompleteSpec, msg)
	}

	if err := policy.ValidateSpecConsistency(effectiveJob.Spec); err != nil {
		return r.refuseJob(ctx, logger, jobID, policy.ReasonInvalidSpec, err.Error())
	}

	err := r.Policy.ValidateJob(effectiveJob)
	if err == nil {
		message := "RenovateJob satisfies the operator's policy"
		if r.Policy.Disabled {
			message = "the policy engine is disabled, so this RenovateJob was not checked"
		}
		if _, condErr := r.Manager.SetAcceptedCondition(ctx, jobID, true, r.Policy.AcceptedReason(), message); condErr != nil {
			logger.Error(condErr, "failed to record the Accepted condition")
		}
		return true
	}

	reason := policy.ReasonFor(err)
	if reason == "" {
		reason = policy.ReasonDestinationNotAllowed
	}

	metricStore.IncPolicyDenial(ctx, "destination")
	return r.refuseJob(ctx, logger, jobID, reason, err.Error())
}

// refuseJob records an Accepted=False condition, removes the schedule and returns
// false, so a refused job stops running until the cause is fixed.
func (r *RenovateJobReconciler) refuseJob(ctx context.Context, logger logr.Logger, jobID crdManager.RenovateJobIdentifier, reason, message string) bool {
	r.Scheduler.RemoveSchedule(jobID.Namespace, jobID.Name)

	// Log only when the refusal is new or its reason changed, not on every reconcile
	// tick, or a persistently-refused job floods the log.
	changed, condErr := r.Manager.SetAcceptedCondition(ctx, jobID, false, reason, message)
	if condErr != nil {
		logger.Error(condErr, "failed to record the Accepted condition")
	} else if changed {
		logger.Info("RenovateJob refused, nothing will run for it until this is fixed",
			"renovateJob", jobID.Name, "namespace", jobID.Namespace, "reason", reason, "message", message)
	}
	return false
}

// missingRequiredSpecFields reports the fields a RenovateJob must carry once its
// template is merged in, or "" when the effective spec is complete. These are
// enforced here, not by the CRD schema, because a template may supply them (so the
// schema marks them optional).
func missingRequiredSpecFields(spec api.RenovateJobSpec) string {
	var missing []string
	if spec.Schedule == "" {
		missing = append(missing, "spec.schedule")
	}
	if spec.Image == "" {
		missing = append(missing, "spec.image")
	}
	if spec.Provider == nil || spec.Provider.Name == "" {
		missing = append(missing, "spec.provider.name")
	}
	if spec.Parallelism <= 0 {
		missing = append(missing, "spec.parallelism")
	}
	if len(missing) == 0 {
		return ""
	}
	return strings.Join(missing, ", ") + " must be set, on the RenovateJob or on the template it references"
}

// ensureWebhookCleanupFinalizer adds the webhook cleanup finalizer while
// webhook sync is on. Once sync is turned off, it removes the operator's
// webhooks first and drops the finalizer only when they are gone: dropped
// earlier, a deletion or a removed webhook block would leave them behind.
func (r *RenovateJobReconciler) ensureWebhookCleanupFinalizer(ctx context.Context, logger logr.Logger, renovateJob *api.RenovateJob, effectiveJob *api.RenovateJob) error {
	// A dangling templateRef leaves the effective spec unknown; leave the finalizer
	// as-is rather than guess whether webhook sync is configured.
	if effectiveJob == nil {
		return nil
	}
	webhook := effectiveJob.Spec.Webhook
	syncEnabled := webhook != nil && webhook.Enabled && webhook.Sync != nil && webhook.Sync.Enabled

	if syncEnabled == controllerutil.ContainsFinalizer(renovateJob, api.FinalizerWebhookCleanup) {
		return nil
	}
	if syncEnabled {
		controllerutil.AddFinalizer(renovateJob, api.FinalizerWebhookCleanup)
		return r.K8sClient.Update(ctx, renovateJob)
	}

	if !r.removeWebhooks(ctx, logger, renovateJob) {
		return nil
	}
	controllerutil.RemoveFinalizer(renovateJob, api.FinalizerWebhookCleanup)
	return r.K8sClient.Update(ctx, renovateJob)
}

func (r *RenovateJobReconciler) handleDeletion(ctx context.Context, logger logr.Logger, renovateJob *api.RenovateJob) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(renovateJob, api.FinalizerWebhookCleanup) {
		return ctrl.Result{}, nil
	}

	// Keep the finalizer while webhooks remain, and try again at a pace a
	// failing platform can take.
	if !r.removeWebhooks(ctx, logger, renovateJob) {
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	controllerutil.RemoveFinalizer(renovateJob, api.FinalizerWebhookCleanup)
	if err := r.K8sClient.Update(ctx, renovateJob); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// removeWebhooks removes the operator's webhooks from the job's repos and
// reports whether the webhook cleanup finalizer can go: once they are gone, or,
// for a job being deleted, once no retry can remove them, recorded in a
// Warning Event. A live job keeps it: it holds nothing up there, and a missing
// Secret can be put back.
func (r *RenovateJobReconciler) removeWebhooks(ctx context.Context, logger logr.Logger, renovateJob *api.RenovateJob) bool {
	jobId := crdManager.RenovateJobIdentifier{Name: renovateJob.Name, Namespace: renovateJob.Namespace}
	err := r.Manager.CleanupWebhooks(ctx, jobId)
	switch {
	case err == nil:
		return true
	case stderrors.Is(err, crdManager.ErrWebhookOperationRunning):
		logger.Info("another webhook operation of this job is running, removing its webhooks later")
		return false
	case stderrors.Is(err, crdManager.ErrWebhookCleanupAbandoned) && !renovateJob.DeletionTimestamp.IsZero():
		// Holding the finalizer would block the deletion, and a namespace
		// teardown with it, for good.
		logger.Error(err, "cannot remove the webhooks, leaving them on the platform")
		r.event(renovateJob, corev1.EventTypeWarning, "WebhookCleanupAbandoned", "RemoveWebhooks",
			"Webhooks left on the platform: "+err.Error())
		return true
	default:
		logger.Error(err, "failed to remove the webhooks, retrying")
		r.event(renovateJob, corev1.EventTypeWarning, "WebhookCleanupFailed", "RemoveWebhooks",
			"Removing webhooks failed, retrying: "+err.Error())
		return false
	}
}

// maxEventNote is the longest note events.k8s.io/v1 accepts.
const maxEventNote = 1024

// event records an Event on the RenovateJob, cutting the note to the API's
// limit, between characters: a longer one is rejected and the Event lost.
func (r *RenovateJobReconciler) event(job *api.RenovateJob, eventType, reason, action, note string) {
	if r.Recorder == nil {
		return
	}
	if len(note) > maxEventNote {
		cut := maxEventNote - len("...")
		for !utf8.RuneStart(note[cut]) {
			cut--
		}
		note = note[:cut] + "..."
	}
	r.Recorder.Eventf(job, nil, eventType, reason, action, "%s", note)
}

func createScheduler(logger logr.Logger, renovateJob *api.RenovateJob, reconciler *RenovateJobReconciler) {
	name := renovateJob.Fullname()
	expr := renovateJob.Spec.Schedule
	jobName := renovateJob.Name
	jobNamespace := renovateJob.Namespace
	f := func() error {
		ctx := context.Background()
		ctx, span := telemetry.StartSpan(ctx, reconcilerTracer, "RenovateJob.ScheduledRun",
			logger.WithName(name),
			trace.WithAttributes(
				semconv.K8SNamespaceName(jobNamespace),
				attribute.String("renovate_operator.renovatejob.name", jobName),
			),
		)
		defer span.End()
		logger := log.FromContext(ctx)

		logger.V(2).Info("Executing schedule for RenovateJob")

		// Re-fetch the RenovateJob to get the latest spec (e.g. updated container image)
		currentJob, err := reconciler.Manager.GetRenovateJob(ctx, jobName, jobNamespace)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			logger.Error(err, "Failed to get current RenovateJob")
			return err
		}

		_, err = reconciler.Discovery.CreateDiscoveryJob(ctx, *currentJob, renovate.DiscoveryJobOptions{TriggerAllProjects: true})
		if stderrors.Is(err, renovate.ErrRenovateJobSuspended) {
			// Suspended after this tick was already due; the reconcile removes the schedule.
			// The status stays Unset, as OTel keeps a status description only on Error,
			// so the attribute is what tells this run from a successful one.
			span.SetAttributes(attribute.Bool("renovate_operator.renovatejob.suspended", true))
			logger.V(1).Info("RenovateJob is suspended, skipping its scheduled run")
			return scheduler.ErrSkipped
		}
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			logger.Error(err, "Failed to create discovery job for RenovateJob")
			return err
		}
		span.SetStatus(codes.Ok, "")
		logger.V(2).Info("Discovery job created, completion handled by job controller")
		return nil
	}

	// adding the schedule if it does not exist
	// if the expression is different it will be updated
	err := reconciler.Scheduler.AddScheduleReplaceExisting(expr, renovateJob.Namespace, renovateJob.Name, f)
	if err != nil {
		logger.Error(err, "Failed to add schedule for RenovateJob")
		return
	}
	logger.V(2).Info("Added schedule for RenovateJob", "schedule", expr)
}

// orphanGracePeriod is how long a project must have been Running before a missing Job makes it
// an orphan. Both lists come from the informer cache, and the executor creates the Job just
// before it marks the project Running, so the project can show up Running before its Job does.
const orphanGracePeriod = 2 * time.Minute

// resetOrphanedRunning resets Running projects whose k8s Job no longer exists (e.g. deleted
// while the operator was scaled down). Uses a single list call to avoid per-project API calls.
// A project that turned Running less than orphanGracePeriod ago is left alone: marking it
// Failed while its Job runs would lose the run's result, since a finished Job is only processed
// for a project that is still Running, and would free its parallelism slot early.
func (r *RenovateJobReconciler) resetOrphanedRunning(ctx context.Context, renovateJob *api.RenovateJob) {
	logger := log.FromContext(ctx)
	jobId := crdManager.RenovateJobIdentifier{Name: renovateJob.Name, Namespace: renovateJob.Namespace}

	runningProjects, err := r.Manager.GetProjectsByStatus(ctx, jobId, api.JobStatusRunning)
	if err != nil {
		logger.Error(err, "failed to get running projects for orphan check")
		return
	}
	if len(runningProjects) == 0 {
		return
	}

	existingJobs, err := crdManager.GetJobsByLabel(ctx, r.K8sClient, crdManager.JobSelector{
		RenovateJobName: renovateJob.Name,
		JobType:         crdManager.ExecutorJobType,
		Namespace:       renovateJob.Namespace,
	})
	if err != nil {
		logger.Error(err, "failed to list executor jobs for orphan check")
		return
	}

	activeProjects := make(map[string]struct{}, len(existingJobs))
	for _, j := range existingJobs {
		if name := j.Annotations[api.ProjectAnnotationKey]; name != "" {
			activeProjects[name] = struct{}{}
		}
	}

	isOrphaned := func(p crdManager.RenovateProjectStatus) bool {
		if p.Status != api.JobStatusRunning {
			return false
		}
		if time.Since(p.LastTransition.Time) < orphanGracePeriod {
			return false
		}
		_, active := activeProjects[p.Name]
		return !active
	}

	if err := r.Manager.UpdateProjectStatusBatched(ctx, isOrphaned, jobId, &types.RenovateStatusUpdate{Status: api.JobStatusFailed}); err != nil {
		logger.Error(err, "failed to reset orphaned running projects")
	}
}

// handleAnnotationTriggers checks for one-shot trigger annotations on the RenovateJob and acts on them:
//   - renovate-operator.mogenius.com/discovery: "true"           → start a discovery run
//   - renovate-operator.mogenius.com/schedule-all: "true"        → set all non-running projects to Scheduled
//   - renovate-operator.mogenius.com/schedule: "org/a,org/b"     → set specific non-running projects to Scheduled
//
// Each annotation is removed once its action succeeds, making triggers idempotent one-shots.
// Note: these are annotations (not labels) because project names may contain slashes.
// effectiveJob carries the template-resolved spec discovery must run with; the raw
// renovateJob carries the trigger annotations to read and remove.
func (r *RenovateJobReconciler) handleAnnotationTriggers(ctx context.Context, logger logr.Logger, renovateJob *api.RenovateJob, effectiveJob *api.RenovateJob) {
	annotations := renovateJob.Annotations
	if len(annotations) == 0 {
		return
	}

	toRemove := make([]string, 0, 3)
	jobId := crdManager.RenovateJobIdentifier{Name: renovateJob.Name, Namespace: renovateJob.Namespace}

	if annotations[api.TriggerDiscoveryAnnotationKey] == "true" {
		_, err := r.Discovery.CreateDiscoveryJob(ctx, *effectiveJob, renovate.DiscoveryJobOptions{})
		switch {
		case stderrors.Is(err, renovate.ErrRenovateJobSuspended):
			// Left in place, so the discovery runs once the job is resumed.
			logger.V(1).Info("discovery trigger held while the RenovateJob is suspended")
		case err != nil:
			logger.Error(err, "failed to trigger discovery")
		default:
			logger.V(1).Info("discovery triggered via annotation")
			toRemove = append(toRemove, api.TriggerDiscoveryAnnotationKey)
		}
	}

	if annotations[api.TriggerScheduleAllAnnotationKey] == "true" {
		isNotRunning := func(p crdManager.RenovateProjectStatus) bool { return p.Status != api.JobStatusRunning }
		if err := r.Manager.UpdateProjectStatusBatched(ctx, isNotRunning, jobId, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled}); err != nil {
			logger.Error(err, "failed to schedule all projects")
		} else {
			logger.V(1).Info("all projects scheduled via annotation")
			toRemove = append(toRemove, api.TriggerScheduleAllAnnotationKey)
		}
	}

	if projectsStr := annotations[api.TriggerScheduleAnnotationKey]; projectsStr != "" {
		projectSet := parseAnnotationProjectList(projectsStr)
		isTargeted := func(p crdManager.RenovateProjectStatus) bool {
			_, ok := projectSet[p.Name]
			return ok && p.Status != api.JobStatusRunning
		}
		if err := r.Manager.UpdateProjectStatusBatched(ctx, isTargeted, jobId, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled}); err != nil {
			logger.Error(err, "failed to schedule projects from annotation")
		} else {
			logger.V(1).Info("projects scheduled via annotation", "projects", projectsStr)
			toRemove = append(toRemove, api.TriggerScheduleAnnotationKey)
		}
	}

	if len(toRemove) == 0 {
		return
	}

	if err := crdManager.RemoveAnnotation(ctx, r.K8sClient, renovateJob, toRemove...); err != nil {
		logger.Error(err, "failed to remove trigger annotations from RenovateJob")
	}
}

func parseAnnotationProjectList(s string) map[string]struct{} {
	parts := strings.Split(s, ",")
	result := make(map[string]struct{}, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			result[p] = struct{}{}
		}
	}
	return result
}

// templateRefKey renders the index/lookup key for a templateRef, defaulting the
// kind to the namespaced RenovateJobTemplate.
func templateRefKey(kind, name string) string {
	if kind == "" {
		kind = api.KindRenovateJobTemplate
	}
	return kind + "/" + name
}

func (r *RenovateJobReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &api.RenovateJob{}, templateRefIndexKey,
		func(obj client.Object) []string {
			ref := obj.(*api.RenovateJob).Spec.TemplateRef
			if ref == nil {
				return nil
			}
			return []string{templateRefKey(ref.Kind, ref.Name)}
		}); err != nil {
		return err
	}

	b := ctrl.NewControllerManagedBy(mgr).
		For(&api.RenovateJob{}).
		Owns(&corev1.ConfigMap{}).
		Watches(&api.RenovateJobTemplate{}, handler.EnqueueRequestsFromMapFunc(r.jobsForNamespacedTemplate))
	if r.ClusterTemplatesEnabled {
		b = b.Watches(&api.ClusterRenovateJobTemplate{}, handler.EnqueueRequestsFromMapFunc(r.jobsForClusterTemplate))
	}
	return b.Complete(r)
}

// jobsForNamespacedTemplate enqueues every RenovateJob in the template's namespace
// that references it, so an edit propagates immediately.
func (r *RenovateJobReconciler) jobsForNamespacedTemplate(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.requestsForTemplateKey(ctx,
		templateRefKey(api.KindRenovateJobTemplate, obj.GetName()),
		client.InNamespace(obj.GetNamespace()))
}

// jobsForClusterTemplate enqueues every RenovateJob in any namespace that
// references the changed cluster-scoped template.
func (r *RenovateJobReconciler) jobsForClusterTemplate(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.requestsForTemplateKey(ctx,
		templateRefKey(api.KindClusterRenovateJobTemplate, obj.GetName()))
}

func (r *RenovateJobReconciler) requestsForTemplateKey(ctx context.Context, key string, opts ...client.ListOption) []reconcile.Request {
	var jobs api.RenovateJobList
	listOpts := append([]client.ListOption{client.MatchingFields{templateRefIndexKey: key}}, opts...)
	if err := r.K8sClient.List(ctx, &jobs, listOpts...); err != nil {
		log.FromContext(ctx).Error(err, "failed to list RenovateJobs for template change", "templateRef", key)
		return nil
	}
	requests := make([]reconcile.Request, 0, len(jobs.Items))
	for i := range jobs.Items {
		requests = append(requests, reconcile.Request{NamespacedName: apitypes.NamespacedName{
			Name:      jobs.Items[i].Name,
			Namespace: jobs.Items[i].Namespace,
		}})
	}
	return requests
}
