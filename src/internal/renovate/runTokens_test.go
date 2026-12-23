package renovate

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"sync"
	"testing"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/config"
	"renovate-operator/gitlabTokens"
	crdManager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/policy"
	"renovate-operator/internal/types"
	"renovate-operator/internal/utils"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// Fails if the run's token Secret is not the last envFrom source, where it
// wins over a RENOVATE_TOKEN in secretRef or extraEnvFrom; if a Job does not
// carry its token's ID for revoking exactly that token; or if annotating
// writes into the RenovateJob's own map.
func TestRunTokenSecretIsMountedLastAndAnnotated(t *testing.T) {
	if err := config.InitializeConfigModule([]config.ConfigItemDescription{
		{Key: "JOB_TIMEOUT_SECONDS", Optional: true, Default: "10"},
	}); err != nil {
		t.Fatal(err)
	}
	job := &api.RenovateJob{
		Spec: api.RenovateJobSpec{
			Provider:     &api.RenovateProvider{Name: "gitlab"},
			SecretRef:    "renovate-env",
			ExtraEnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "extra"}}}},
			Metadata:     &api.RenovateJobMetadata{Annotations: map[string]string{"team": "a"}},
		},
	}
	cases := map[string]struct {
		job        *batchv1.Job
		wantSecret string
		wantID     string
	}{
		"executor":  {newRenovateJob(job, "team-a/app", withGitlabToken("rj-gitlab-token-abc", 1234)), "rj-gitlab-token-abc", "1234"},
		"discovery": {newDiscoveryJob(job, withGitlabToken("rj-gitlab-token-def", 99)), "rj-gitlab-token-def", "99"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if d := cmp.Diff([]string{"renovate-env", "extra", c.wantSecret}, envFromSecrets(t, c.job)); d != "" {
				t.Errorf("envFrom Secrets, the run's token must be the last envFrom source (-want +got):\n%s", d)
			}
			if got := c.job.Annotations[api.RunTokenIDAnnotationKey]; got != c.wantID {
				t.Errorf("token-id annotation %q, want %q", got, c.wantID)
			}
		})
	}
	if d := cmp.Diff(map[string]string{"team": "a"}, job.Spec.Metadata.Annotations); d != "" {
		t.Errorf("annotating the Job must not write into the RenovateJob spec's map (-want +got):\n%s", d)
	}
	if v, ok := newRenovateJob(job, "team-a/app").Annotations[api.RunTokenIDAnnotationKey]; ok {
		t.Errorf("a Job without a token carries token-id %q", v)
	}
}

// envFromSecrets lists the Secrets a Job's container takes its environment
// from, in order.
func envFromSecrets(t *testing.T, job *batchv1.Job) []string {
	t.Helper()
	var names []string
	for _, s := range expectContainer(t, job).EnvFrom {
		if s.SecretRef != nil {
			names = append(names, s.SecretRef.Name)
		}
	}
	return names
}

// readyTokenJob is a RenovateJob whose runs get their own GitLab token, with
// CredentialsReady True and room for one run.
func readyTokenJob() api.RenovateJob {
	job := policyJob("rj", "https://gitlab.example.com/api/v4")
	job.Spec.Provider.Name = "gitlab"
	job.Spec.Parallelism = 1
	job.Spec.RunTokens.Gitlab = &api.GitlabRunTokens{SecretName: "minter", TokenSecretKey: "token"}
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type: api.ConditionCredentialsReady, Status: metav1.ConditionTrue, Reason: gitlabTokens.ReasonReady,
	})
	return job
}

// notReadyTokenJob is readyTokenJob with its CredentialsReady condition False.
func notReadyTokenJob() api.RenovateJob {
	job := readyTokenJob()
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type: api.ConditionCredentialsReady, Status: metav1.ConditionFalse, Reason: gitlabTokens.ReasonMintingTokenInvalid,
	})
	return job
}

// tokenJobPolicy accepts readyTokenJob.
func tokenJobPolicy() policy.Policy {
	return policy.Policy{AllowedHosts: []string{"gitlab.example.com"}, AllowedImages: []string{"renovate/renovate"}}
}

// Fails if a run of a job that needs its own GitLab token is dispatched while
// the operator cannot create one: without a minter, or while the job's
// CredentialsReady condition is not True.
func TestAcceptedCandidatesHoldATokenJobUntilItsTokensCanBeCreated(t *testing.T) {
	mgr := &fakeJobManager{
		getProjectsByStatusFn: func(context.Context, crdManager.RenovateJobIdentifier, api.RenovateProjectStatus) ([]crdManager.RenovateProjectStatus, error) {
			return []crdManager.RenovateProjectStatus{{Name: "team-a/app", Status: api.JobStatusScheduled}}, nil
		},
	}
	cases := map[string]struct {
		job    api.RenovateJob
		minter gitlabTokens.Minter
		want   []string
	}{
		"without a minter": {job: readyTokenJob()},
		"not ready":        {job: notReadyTokenJob(), minter: fakeMinter{}},
		"ready":            {job: readyTokenJob(), minter: fakeMinter{}, want: []string{"team-a/app"}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			e := &renovateExecutor{logger: testLogger, policy: tokenJobPolicy(), manager: mgr, gitlab: c.minter}
			var got []string
			for _, candidate := range e.acceptedCandidates(context.Background(), []api.RenovateJob{c.job}) {
				got = append(got, candidate.project.Name)
			}
			if d := cmp.Diff(c.want, got); d != "" {
				t.Errorf("dispatched projects (-want +got):\n%s", d)
			}
		})
	}
}

// fakeMinter is a Minter whose PrepareExecutor a test sets. Its discovery runs
// get token 77 in Secret rj-gitlab-token-disc. It records every other call it
// answers in calls; its other methods panic.
type fakeMinter struct {
	gitlabTokens.Minter
	prepareExecutor func(project string) (gitlabTokens.Prepared, error)
	// PrepareDiscovery's error, when set
	discoveryErr error
	calls        *[]string
}

func (f fakeMinter) PrepareExecutor(_ context.Context, _ *api.RenovateJob, project string) (gitlabTokens.Prepared, error) {
	return f.prepareExecutor(project)
}

func (f fakeMinter) PrepareDiscovery(context.Context, *api.RenovateJob) (gitlabTokens.Prepared, error) {
	*f.calls = append(*f.calls, "PrepareDiscovery")
	if f.discoveryErr != nil {
		return gitlabTokens.Prepared{}, f.discoveryErr
	}
	return gitlabTokens.Prepared{SecretName: "rj-gitlab-token-disc", TokenID: 77}, nil
}

func (f fakeMinter) HandOver(_ context.Context, secretName string, job *batchv1.Job) error {
	*f.calls = append(*f.calls, fmt.Sprintf("HandOver %q to %s", secretName, job.Name))
	return nil
}

func (f fakeMinter) RevokeExecutor(_ context.Context, _ *api.RenovateJob, project string, onlyID int64) error {
	*f.calls = append(*f.calls, fmt.Sprintf("RevokeExecutor %s %d", project, onlyID))
	return nil
}

func (f fakeMinter) RevokeDiscovery(_ context.Context, _ *api.RenovateJob, onlyID int64) error {
	*f.calls = append(*f.calls, fmt.Sprintf("RevokeDiscovery %d", onlyID))
	return nil
}

// Fails if a run whose token could not be created stays queued, where the
// executor would try again on every tick, or if a run is failed while its
// RenovateJob is not ready or is being deleted.
func TestDispatchFailsARunWhoseTokenCouldNotBeCreated(t *testing.T) {
	cases := map[string]struct {
		mintErr error
		want    api.RenovateProjectStatus
	}{
		"token not created": {errors.New("creating the token: 500 Internal Server Error"), api.JobStatusFailed},
		"job not ready":     {gitlabTokens.ErrNotReady, api.JobStatusScheduled},
		"job being deleted": {fmt.Errorf("%w: it is being deleted", gitlabTokens.ErrNotReady), api.JobStatusScheduled},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			// Priority is a trigger that came in while queued.
			state := &api.RenovateProjectState{Status: api.JobStatusScheduled, Priority: 5}
			mgr := &fakeJobManager{
				getProjectsByStatusFn: func(_ context.Context, _ crdManager.RenovateJobIdentifier, status api.RenovateProjectStatus) ([]crdManager.RenovateProjectStatus, error) {
					if status != state.Status {
						return nil, nil
					}
					return []crdManager.RenovateProjectStatus{{Name: "team-a/app", Status: state.Status}}, nil
				},
				updateProjectStatusFn: func(_ context.Context, _ string, _ crdManager.RenovateJobIdentifier, update *types.RenovateStatusUpdate) error {
					utils.GetUpdateStatusForProject(state, update)
					return nil
				},
			}
			job := readyTokenJob()
			scheme := policyScheme(t)
			c := fake.NewClientBuilder().WithScheme(scheme).Build()
			e := &renovateExecutor{
				client:  c,
				scheme:  scheme,
				logger:  testLogger,
				policy:  tokenJobPolicy(),
				manager: mgr,
				gitlab: fakeMinter{prepareExecutor: func(string) (gitlabTokens.Prepared, error) {
					return gitlabTokens.Prepared{}, tc.mintErr
				}},
			}

			if err := e.dispatchScheduled(context.Background(), []api.RenovateJob{job}, 0, map[string]int{}, executionOptions{}); err != nil {
				t.Fatal(err)
			}
			if state.Status != tc.want {
				t.Errorf("project status %s, want %s", state.Status, tc.want)
			}
			if jobs := createdJobs(t, c); len(jobs) != 0 {
				t.Errorf("created %d Kubernetes Jobs, want none", len(jobs))
			}
		})
	}
}

// Fails if a tick creates more tokens than it creates at once: the first would
// wait for its Job while the others are created and accepted, and the sweep
// could revoke it before the Job exists. Also fails if a run without a token
// counts against that cap.
func TestDispatchCreatesAtMostMaxParallelMintsTokensATick(t *testing.T) {
	valkeyForwardConfig(t)
	var projects []crdManager.RenovateProjectStatus
	for i := range maxParallelMints + 2 {
		projects = append(projects, crdManager.RenovateProjectStatus{Name: "team-a/app-" + strconv.Itoa(i)})
	}
	mgr := &fakeJobManager{
		getProjectsByStatusFn: func(_ context.Context, job crdManager.RenovateJobIdentifier, status api.RenovateProjectStatus) ([]crdManager.RenovateProjectStatus, error) {
			switch {
			case status != api.JobStatusScheduled:
				return nil, nil
			case job.Name == "plain":
				return []crdManager.RenovateProjectStatus{{Name: "team-b/lib"}}, nil
			}
			return projects, nil
		},
		updateProjectStatusFn: func(context.Context, string, crdManager.RenovateJobIdentifier, *types.RenovateStatusUpdate) error {
			return nil
		},
	}
	job := readyTokenJob()
	job.Spec.Parallelism = int32(len(projects))
	plain := readyTokenJob()
	plain.Name = "plain"
	plain.Spec.RunTokens.Gitlab = nil
	scheme := policyScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		queuedProject("plain", "team-b/lib"),
	).Build()
	var mu sync.Mutex
	mints := 0
	var calls []string // the HandOver of the run without a token
	e := &renovateExecutor{
		client:  c,
		scheme:  scheme,
		logger:  testLogger,
		policy:  tokenJobPolicy(),
		manager: mgr,
		gitlab: fakeMinter{calls: &calls, prepareExecutor: func(string) (gitlabTokens.Prepared, error) {
			mu.Lock()
			defer mu.Unlock()
			mints++
			return gitlabTokens.Prepared{}, errors.New("not needed here")
		}},
	}

	if err := e.dispatchScheduled(context.Background(), []api.RenovateJob{job, plain}, 0, map[string]int{}, executionOptions{}); err != nil {
		t.Fatal(err)
	}
	if mints != maxParallelMints {
		t.Errorf("created %d tokens in one tick, want %d", mints, maxParallelMints)
	}
	var started []string
	for _, j := range createdJobs(t, c) {
		started = append(started, j.Annotations[api.ProjectAnnotationKey])
	}
	if d := cmp.Diff([]string{"team-b/lib"}, started); d != "" {
		t.Errorf("projects whose Job was created (-want +got):\n%s", d)
	}
}

// queuedProject is the RenovateProject of a queued run.
func queuedProject(job, project string) *api.RenovateProject {
	return &api.RenovateProject{
		ObjectMeta: metav1.ObjectMeta{Name: utils.RenovateProjectCRDName(job, project), Namespace: "default"},
		Status:     api.RenovateProjectState{Status: api.JobStatusScheduled},
	}
}

// queuedManager is a fakeJobManager whose RenovateJobs have one project
// queued each, by job name, and that takes every status update.
func queuedManager(queued map[string]string) *fakeJobManager {
	return &fakeJobManager{
		getProjectsByStatusFn: func(_ context.Context, job crdManager.RenovateJobIdentifier, status api.RenovateProjectStatus) ([]crdManager.RenovateProjectStatus, error) {
			if status != api.JobStatusScheduled {
				return nil, nil
			}
			return []crdManager.RenovateProjectStatus{{Name: queued[job.Name], Status: api.JobStatusScheduled}}, nil
		},
		updateProjectStatusFn: func(context.Context, string, crdManager.RenovateJobIdentifier, *types.RenovateStatusUpdate) error {
			return nil
		},
	}
}

// Fails if a run of a job that does not use runTokens.gitlab gets a
// token, or if a run's token does not reach its Job: mounted from its Secret,
// its ID on the Job for revoking, and the Secret handed over to that Job.
func TestDispatchHandsEachRunItsOwnToken(t *testing.T) {
	valkeyForwardConfig(t)
	plain := readyTokenJob()
	plain.Name = "plain"
	plain.Spec.RunTokens.Gitlab = nil
	scheme := policyScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		queuedProject("rj", "team-a/app"),
		queuedProject("plain", "team-b/lib"),
	).Build()
	var calls []string
	e := &renovateExecutor{
		client:  c,
		scheme:  scheme,
		logger:  testLogger,
		policy:  tokenJobPolicy(),
		manager: queuedManager(map[string]string{"rj": "team-a/app", "plain": "team-b/lib"}),
		gitlab: fakeMinter{calls: &calls, prepareExecutor: func(project string) (gitlabTokens.Prepared, error) {
			if project != "team-a/app" {
				t.Errorf("PrepareExecutor(%s), whose job does not use runTokens.gitlab", project)
			}
			return gitlabTokens.Prepared{SecretName: "rj-gitlab-token-abc", TokenID: 1234}, nil
		}},
	}

	if err := e.dispatchScheduled(context.Background(), []api.RenovateJob{readyTokenJob(), plain}, 0, map[string]int{}, executionOptions{}); err != nil {
		t.Fatal(err)
	}
	type run struct {
		Project, TokenID string
		Secrets          []string
	}
	handedOver := map[string]string{"team-a/app": "rj-gitlab-token-abc", "team-b/lib": ""}
	var got []run
	var wantCalls []string
	for _, j := range createdJobs(t, c) {
		project := j.Annotations[api.ProjectAnnotationKey]
		got = append(got, run{project, j.Annotations[api.RunTokenIDAnnotationKey], envFromSecrets(t, &j)})
		wantCalls = append(wantCalls, fmt.Sprintf("HandOver %q to %s", handedOver[project], j.Name))
	}
	byProject := cmpopts.SortSlices(func(a, b run) bool { return a.Project < b.Project })
	if d := cmp.Diff([]run{
		{Project: "team-a/app", TokenID: "1234", Secrets: []string{"rj-gitlab-token-abc"}},
		{Project: "team-b/lib"},
	}, got, byProject); d != "" {
		t.Errorf("created Jobs (-want +got):\n%s", d)
	}
	if d := cmp.Diff(wantCalls, calls, cmpopts.SortSlices(func(a, b string) bool { return a < b })); d != "" {
		t.Errorf("Minter calls (-want +got):\n%s", d)
	}
}

// refuseCreating makes creating an object of kind's type fail with err.
func refuseCreating(kind client.Object, err error) interceptor.Funcs {
	return interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if reflect.TypeOf(obj) == reflect.TypeOf(kind) {
			return err
		}
		return c.Create(ctx, obj, opts...)
	}}
}

// Fails if a tick that stops before a run's Job exists leaves that run's
// token, or the tokens of the runs picked after it, for the sweep: when the
// redis Secret, the RenovateProject or the Job itself cannot be had. Also
// fails if a tick that stops once the run's Job exists, as when its status
// cannot be updated, revokes that run's token, or leaves the later runs'.
func TestDispatchRevokesTheTokenOfARunWhoseJobWasNotCreated(t *testing.T) {
	valkeyForwardConfig(t)
	job, later := readyTokenJob(), readyTokenJob()
	later.Name = "later"
	refused := errors.New("refused")
	revokeBoth := []string{"RevokeExecutor team-a/app 1234", "RevokeExecutor team-b/lib 5678"}
	cases := map[string]struct {
		funcs        interceptor.Funcs
		projects     bool
		refuseStatus bool
		wantErr      string
		// the RevokeExecutor calls, after a HandOver for each Job created
		wantRevokes []string
	}{
		"redis Secret not created": {funcs: refuseCreating(&corev1.Secret{}, refused), projects: true,
			wantErr: "failed to create redis url secret: creating redis url secret: refused", wantRevokes: revokeBoth},
		"RenovateProject missing": {wantErr: `failed to get RenovateProject for team-a/app: renovateprojects.renovate-operator.mogenius.com "` +
			utils.RenovateProjectCRDName("rj", "team-a/app") + `" not found`, wantRevokes: revokeBoth},
		"Job not created": {funcs: refuseCreating(&batchv1.Job{}, refused), projects: true,
			wantErr:     "failed to create RenovateJob for project team-a/app: creating job with generateName " + utils.ExecutorJobName(&job, "team-a/app") + ": refused",
			wantRevokes: revokeBoth},
		"status not updated": {projects: true, refuseStatus: true, wantErr: "refused", wantRevokes: revokeBoth[1:]},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			scheme := policyScheme(t)
			builder := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(c.funcs)
			if c.projects {
				builder = builder.WithObjects(
					queuedProject("rj", "team-a/app"),
					queuedProject("later", "team-b/lib"),
				)
			}
			cl := builder.Build()
			mgr := queuedManager(map[string]string{"rj": "team-a/app", "later": "team-b/lib"})
			if c.refuseStatus {
				mgr.updateProjectStatusFn = func(context.Context, string, crdManager.RenovateJobIdentifier, *types.RenovateStatusUpdate) error {
					return refused
				}
			}
			var calls []string
			e := &renovateExecutor{
				client:  cl,
				scheme:  scheme,
				logger:  testLogger,
				policy:  tokenJobPolicy(),
				manager: mgr,
				gitlab: fakeMinter{calls: &calls, prepareExecutor: func(project string) (gitlabTokens.Prepared, error) {
					if project == "team-b/lib" {
						return gitlabTokens.Prepared{SecretName: "later-gitlab-token-def", TokenID: 5678}, nil
					}
					return gitlabTokens.Prepared{SecretName: "rj-gitlab-token-abc", TokenID: 1234}, nil
				}},
			}

			err := e.dispatchScheduled(context.Background(), []api.RenovateJob{job, later}, 0, map[string]int{}, executionOptions{})
			if err == nil || err.Error() != c.wantErr {
				t.Errorf("dispatchScheduled: %v, want %q", err, c.wantErr)
			}
			var want []string
			for _, j := range createdJobs(t, cl) {
				want = append(want, fmt.Sprintf("HandOver %q to %s", "rj-gitlab-token-abc", j.Name))
			}
			if d := cmp.Diff(append(want, c.wantRevokes...), calls); d != "" {
				t.Errorf("Minter calls (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if a tick that stops early revokes the token of a run whose Job
// exists, keeps the tokens of the runs it picked from the failing one on, or
// asks to revoke for a run that got no token.
func TestRevokeUnusedRevokesTheTokensOfRunsNotStarted(t *testing.T) {
	job := readyTokenJob()
	var picked []scheduledCandidate
	for _, project := range []string{"team-a/started", "team-a/failed", "team-a/no-token", "team-a/later"} {
		picked = append(picked, scheduledCandidate{project: crdManager.RenovateProjectStatus{Name: project}, renovateJob: &job})
	}
	tokens := []mintResult{{Prepared: gitlabTokens.Prepared{TokenID: 11}}, {Prepared: gitlabTokens.Prepared{TokenID: 12}}, {}, {Prepared: gitlabTokens.Prepared{TokenID: 14}}}
	var calls []string
	e := &renovateExecutor{gitlab: fakeMinter{calls: &calls}}

	e.revokeUnused(context.Background(), picked[1:], tokens[1:])
	if d := cmp.Diff([]string{"RevokeExecutor team-a/failed 12", "RevokeExecutor team-a/later 14"}, calls); d != "" {
		t.Errorf("Minter calls (-want +got):\n%s", d)
	}
}

// Fails if the end of a run does not revoke the token its Job was started
// with, or revokes for a Job started without a token or of a job that no
// longer uses runTokens.gitlab.
func TestAFinishedRunRevokesTheTokenItsJobCarries(t *testing.T) {
	plain := readyTokenJob()
	plain.Spec.RunTokens.Gitlab = nil
	cases := map[string]struct {
		renovateJob api.RenovateJob
		annotations map[string]string
		want        []string
	}{
		"the Job's token":                            {readyTokenJob(), map[string]string{api.RunTokenIDAnnotationKey: "1234"}, []string{"RevokeExecutor team-a/app 1234"}},
		"a Job without a token":                      {readyTokenJob(), nil, nil},
		"a job that no longer uses runTokens.gitlab": {plain, map[string]string{api.RunTokenIDAnnotationKey: "1234"}, nil},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			k8sJob := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: "rj-team-a-app", Namespace: "default", Annotations: c.annotations},
				Status:     batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}},
			}
			mgr := &fakeJobManager{
				getJobFn: func(context.Context, string, string) (*api.RenovateJob, error) { return &c.renovateJob, nil },
				getProjectsByStatusFn: func(context.Context, crdManager.RenovateJobIdentifier, api.RenovateProjectStatus) ([]crdManager.RenovateProjectStatus, error) {
					return []crdManager.RenovateProjectStatus{{Name: "team-a/app", Status: api.JobStatusRunning}}, nil
				},
				updateProjectStatusFn: func(context.Context, string, crdManager.RenovateJobIdentifier, *types.RenovateStatusUpdate) error {
					return nil
				},
			}
			scheme := policyScheme(t)
			var calls []string
			e := NewRenovateExecutor(scheme, mgr, fake.NewClientBuilder().WithScheme(scheme).WithObjects(k8sJob).Build(), testLogger, nil,
				fakeLogStore{}, &fakePodLogReader{}, tokenJobPolicy(), WithGitlabTokens(fakeMinter{calls: &calls}))

			if err := e.ProcessProjectJobResult(context.Background(), k8sJob, "team-a/app", crdManager.RenovateJobIdentifier{Name: "rj", Namespace: "default"}); err != nil {
				t.Fatal(err)
			}
			if d := cmp.Diff(c.want, calls); d != "" {
				t.Errorf("Minter calls (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if a discovery run of a job that needs its own GitLab token starts
// while the operator cannot create one: without a minter, or while the job's
// CredentialsReady condition is not True.
func TestCreateDiscoveryJobRefusesATokenJobThatCannotGetAToken(t *testing.T) {
	valkeyForwardConfig(t)
	cases := map[string]struct {
		job    api.RenovateJob
		minter bool
	}{
		"without a minter": {job: readyTokenJob()},
		"not ready":        {job: notReadyTokenJob(), minter: true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			scheme := policyScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).Build()
			var calls []string
			var opts []Option
			if c.minter {
				opts = append(opts, WithGitlabTokens(fakeMinter{calls: &calls}))
			}
			da := NewDiscoveryAgent(scheme, cl, testLogger, nil, nil, tokenJobPolicy(), opts...)

			if _, err := da.CreateDiscoveryJob(context.Background(), c.job, DiscoveryJobOptions{}); !errors.Is(err, gitlabTokens.ErrNotReady) {
				t.Errorf("CreateDiscoveryJob: %v, want %v", err, gitlabTokens.ErrNotReady)
			}
			if jobs := createdJobs(t, cl); len(jobs) != 0 {
				t.Errorf("created %d Kubernetes Jobs, want none", len(jobs))
			}
			if d := cmp.Diff([]string(nil), calls); d != "" {
				t.Errorf("Minter calls (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if a discovery run of a job that uses runTokens.gitlab does
// not get its own token, mounted from its Secret, with its ID on the Job and
// the Secret handed over to the Job, or if the end of the run revokes anything
// but that token.
func TestADiscoveryRunGetsItsOwnTokenAndRevokesIt(t *testing.T) {
	valkeyForwardConfig(t)
	job := readyTokenJob()
	scheme := policyScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	mgr := &fakeJobManager{getJobFn: func(context.Context, string, string) (*api.RenovateJob, error) { return &job, nil }}
	var calls []string
	da := NewDiscoveryAgent(scheme, c, testLogger, mgr, nil, tokenJobPolicy(), WithGitlabTokens(fakeMinter{calls: &calls}))

	if _, err := da.CreateDiscoveryJob(context.Background(), job, DiscoveryJobOptions{}); err != nil {
		t.Fatal(err)
	}
	jobs := createdJobs(t, c)
	if len(jobs) != 1 {
		t.Fatalf("created %d Kubernetes Jobs, want 1", len(jobs))
	}
	run := jobs[0]
	if d := cmp.Diff([]string{"rj-gitlab-token-disc"}, envFromSecrets(t, &run)); d != "" {
		t.Errorf("envFrom Secrets (-want +got):\n%s", d)
	}
	if got := run.Annotations[api.RunTokenIDAnnotationKey]; got != "77" {
		t.Errorf("token-id annotation %q, want 77", got)
	}

	run.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
	if err := da.ProcessDiscoveryJobResult(context.Background(), &run, crdManager.RenovateJobIdentifier{Name: "rj", Namespace: "default"}); err != nil {
		t.Fatal(err)
	}
	if d := cmp.Diff([]string{
		"PrepareDiscovery",
		fmt.Sprintf("HandOver %q to %s", "rj-gitlab-token-disc", run.Name),
		"RevokeDiscovery 77",
	}, calls); d != "" {
		t.Errorf("Minter calls (-want +got):\n%s", d)
	}
}

// Fails if a discovery run that gets no token leaves anything behind, as a
// Valkey Secret made before the token would be: nothing owns it.
func TestADiscoveryRunThatGetsNoTokenLeavesNothingBehind(t *testing.T) {
	valkeyForwardConfig(t)
	scheme := policyScheme(t)
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	var calls []string
	da := NewDiscoveryAgent(scheme, cl, testLogger, nil, nil, tokenJobPolicy(),
		WithGitlabTokens(fakeMinter{calls: &calls, discoveryErr: errors.New("refused")}))

	const want = "failed to create the discovery run's GitLab token: refused"
	if _, err := da.CreateDiscoveryJob(context.Background(), readyTokenJob(), DiscoveryJobOptions{}); err == nil || err.Error() != want {
		t.Errorf("CreateDiscoveryJob: %v, want %q", err, want)
	}
	if d := cmp.Diff([]string{"PrepareDiscovery"}, calls); d != "" {
		t.Errorf("Minter calls (-want +got):\n%s", d)
	}
	secrets := &corev1.SecretList{}
	if err := cl.List(context.Background(), secrets); err != nil {
		t.Fatal(err)
	}
	if len(secrets.Items) != 0 || len(createdJobs(t, cl)) != 0 {
		t.Errorf("left %d Secrets and %d Jobs, want none", len(secrets.Items), len(createdJobs(t, cl)))
	}
}

// Fails if a discovery run that stops after it got its token, before its Job
// exists, leaves the token for the sweep: when its Valkey Secret or its Job
// cannot be created.
func TestADiscoveryRunWhoseJobIsNotCreatedRevokesItsToken(t *testing.T) {
	valkeyForwardConfig(t)
	job := readyTokenJob()
	refused := errors.New("refused")
	cases := map[string]struct {
		funcs   interceptor.Funcs
		wantErr string
	}{
		"no Valkey Secret": {refuseCreating(&corev1.Secret{}, refused), "failed to create redis url secret: creating redis url secret: refused"},
		"no Job": {refuseCreating(&batchv1.Job{}, refused),
			"failed to create discovery job: creating job with generateName " + utils.DiscoveryJobName(&job) + ": refused"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			scheme := policyScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(c.funcs).Build()
			var calls []string
			da := NewDiscoveryAgent(scheme, cl, testLogger, nil, nil, tokenJobPolicy(), WithGitlabTokens(fakeMinter{calls: &calls}))

			if _, err := da.CreateDiscoveryJob(context.Background(), job, DiscoveryJobOptions{}); err == nil || err.Error() != c.wantErr {
				t.Errorf("CreateDiscoveryJob: %v, want %q", err, c.wantErr)
			}
			if d := cmp.Diff([]string{"PrepareDiscovery", "RevokeDiscovery 77"}, calls); d != "" {
				t.Errorf("Minter calls (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if a run goes by what its project asked for before the token was
// created: a dry run asked for meanwhile would write, and a cancelled run
// would start. Also fails if a run that does not start keeps its token.
func TestARunGoesByItsProjectOnceItsTokenIsCreated(t *testing.T) {
	valkeyForwardConfig(t)
	cases := map[string]struct {
		change func(*api.RenovateProjectState)
		// the dry-run annotation of each Job created
		wantJobs  []string
		wantCalls []string
	}{
		"dry run asked for": {
			change:   func(st *api.RenovateProjectState) { st.ExecutionOptions = &api.RenovateExecutionOptions{DryRun: true} },
			wantJobs: []string{"true"},
		},
		"cancelled": {
			change:    func(st *api.RenovateProjectState) { st.Status = api.JobStatusCancelled },
			wantCalls: []string{"RevokeExecutor team-a/app 1234"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			scheme := policyScheme(t)
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(queuedProject("rj", "team-a/app")).Build()
			var calls []string
			e := &renovateExecutor{
				client: c, scheme: scheme, logger: testLogger, policy: tokenJobPolicy(),
				manager: queuedManager(map[string]string{"rj": "team-a/app"}),
				gitlab: fakeMinter{calls: &calls, prepareExecutor: func(string) (gitlabTokens.Prepared, error) {
					rp := &api.RenovateProject{}
					if err := c.Get(context.Background(), client.ObjectKeyFromObject(queuedProject("rj", "team-a/app")), rp); err != nil {
						return gitlabTokens.Prepared{}, err
					}
					tc.change(&rp.Status)
					return gitlabTokens.Prepared{SecretName: "rj-gitlab-token-1234", TokenID: 1234}, c.Update(context.Background(), rp)
				}},
			}
			if err := e.dispatchScheduled(context.Background(), []api.RenovateJob{readyTokenJob()}, 0, map[string]int{}, executionOptions{}); err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, j := range createdJobs(t, c) {
				got = append(got, j.Annotations[api.DryRunAnnotationKey])
				tc.wantCalls = append(tc.wantCalls, fmt.Sprintf("HandOver %q to %s", "rj-gitlab-token-1234", j.Name))
			}
			if d := cmp.Diff(tc.wantJobs, got); d != "" {
				t.Errorf("dry-run annotations of the created Jobs (-want +got):\n%s", d)
			}
			if d := cmp.Diff(tc.wantCalls, calls); d != "" {
				t.Errorf("Minter calls (-want +got):\n%s", d)
			}
		})
	}
}

// Fails if a run that needs no GitLab token waits until other runs have
// theirs: a GitLab that answers slowly would hold up every other platform.
func TestRunsWithoutATokenStartFirst(t *testing.T) {
	valkeyForwardConfig(t)
	plain := readyTokenJob()
	plain.Name = "plain"
	plain.Spec.RunTokens.Gitlab = nil
	scheme := policyScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(queuedProject("rj", "team-a/app"), queuedProject("plain", "team-b/lib")).Build()
	var calls, started []string
	e := &renovateExecutor{
		client: c, scheme: scheme, logger: testLogger, policy: tokenJobPolicy(),
		manager: queuedManager(map[string]string{"rj": "team-a/app", "plain": "team-b/lib"}),
		gitlab: fakeMinter{calls: &calls, prepareExecutor: func(string) (gitlabTokens.Prepared, error) {
			for _, j := range createdJobs(t, c) {
				started = append(started, j.Annotations[api.ProjectAnnotationKey])
			}
			return gitlabTokens.Prepared{SecretName: "rj-gitlab-token-1234", TokenID: 1234}, nil
		}},
	}
	if err := e.dispatchScheduled(context.Background(), []api.RenovateJob{readyTokenJob(), plain}, 0, map[string]int{}, executionOptions{}); err != nil {
		t.Fatal(err)
	}
	if d := cmp.Diff([]string{"team-b/lib"}, started); d != "" {
		t.Errorf("projects started before the token was created (-want +got):\n%s", d)
	}
}
