package renovate

import (
	"context"
	"errors"
	"strconv"
	"sync"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/gitlabTokens"
	crdManager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/types"

	batchv1 "k8s.io/api/batch/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// Option configures the executor and the discovery agent.
type Option func(*options)

type options struct {
	gitlab gitlabTokens.Minter
}

// WithGitlabTokens gives runs of RenovateJobs with spec.runTokens.gitlab
// their own GitLab token. Without it such runs never start.
func WithGitlabTokens(m gitlabTokens.Minter) Option {
	return func(o *options) { o.gitlab = m }
}

func applyOptions(opts []Option) options {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// maxParallelMints caps the tokens an executor tick creates, all at once, as
// the operator caps other external API parallelism.
const maxParallelMints = 10

type mintResult struct {
	gitlabTokens.Prepared
	err error
}

// prepareTokens creates the GitLab tokens of the candidates, in parallel. Each creation waits until GitLab accepts the token, which takes a
// few seconds, so doing them one after another would stall the tick.
func (e *renovateExecutor) prepareTokens(ctx context.Context, candidates []scheduledCandidate) []mintResult {
	results := make([]mintResult, len(candidates))
	var wg sync.WaitGroup
	for i := range candidates {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := candidates[i]
			prepared, err := e.gitlab.PrepareExecutor(ctx, c.renovateJob, c.project.Name)
			results[i] = mintResult{Prepared: prepared, err: err}
		}(i)
	}
	wg.Wait()
	return results
}

// handleMintError fails the run of a project whose token could not be
// created; its executorToken status has the error. A project only fails from
// Running, so it goes through Running first. While the RenovateJob cannot get
// tokens the project stays queued instead.
func (e *renovateExecutor) handleMintError(ctx context.Context, jobId crdManager.RenovateJobIdentifier, project string, err error) {
	logger := log.FromContext(ctx).WithValues("renovateJob", jobId.Name, "namespace", jobId.Namespace, "project", project)
	if errors.Is(err, gitlabTokens.ErrNotReady) {
		logger.V(1).Info("not starting this run yet", "reason", err.Error())
		return
	}
	logger.Error(err, "could not create the run's GitLab token, failing this run")
	for _, status := range []api.RenovateProjectStatus{api.JobStatusRunning, api.JobStatusFailed} {
		if err := e.manager.UpdateProjectStatus(ctx, project, jobId, &types.RenovateStatusUpdate{Status: status}); err != nil {
			logger.Error(err, "failed to mark the project failed")
			return
		}
	}
}

// revokeUnused revokes tokens created for candidates whose Job was never
// created, so they do not wait for the sweep.
func (e *renovateExecutor) revokeUnused(ctx context.Context, candidates []scheduledCandidate, results []mintResult) {
	for i := range candidates {
		if results[i].TokenID == 0 {
			continue
		}
		if err := e.gitlab.RevokeExecutor(ctx, candidates[i].renovateJob, candidates[i].project.Name, results[i].TokenID); err != nil {
			log.FromContext(ctx).Error(err, "failed to revoke an unused token; the sweep retries", "project", candidates[i].project.Name)
		}
	}
}

// tokenIDOf reads the token ID a Job was started with, zero for none.
func tokenIDOf(job *batchv1.Job) int64 {
	if job == nil {
		return 0
	}
	id, _ := strconv.ParseInt(job.Annotations[api.RunTokenIDAnnotationKey], 10, 64)
	return id
}

// revokeFinished revokes the token of a run that ended: only the one its Job
// was started with, so a Job replayed after a restart never revokes a newer
// run's token. A Job without the annotation started without a token.
func (e *renovateExecutor) revokeFinished(ctx context.Context, k8sJob *batchv1.Job, jobName, namespace, project string) {
	tokenID := tokenIDOf(k8sJob)
	if e.gitlab == nil || tokenID == 0 {
		return
	}
	job, err := e.manager.GetRenovateJob(ctx, jobName, namespace)
	if err != nil || !gitlabTokens.Enabled(job) {
		return
	}
	if err := e.gitlab.RevokeExecutor(ctx, job, project, tokenID); err != nil {
		log.FromContext(ctx).Error(err, "failed to revoke a finished run's token; the sweep retries", "project", project)
	}
}

func (d *discoveryAgent) revokeFinished(ctx context.Context, job *api.RenovateJob, tokenID int64) {
	if d.gitlab == nil || tokenID == 0 || !gitlabTokens.Enabled(job) {
		return
	}
	if err := d.gitlab.RevokeDiscovery(ctx, job, tokenID); err != nil {
		log.FromContext(ctx).Error(err, "failed to revoke a finished discovery run's token; the sweep retries", "renovateJob", job.Name)
	}
}
