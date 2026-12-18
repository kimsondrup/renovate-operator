// Package gitlabTokens creates a short-lived GitLab fine-grained personal
// access token for every Renovate run of a RenovateJob with
// spec.runTokens.gitlab, records it before the run starts and revokes
// it when the run ends, whatever way it ends.
package gitlabTokens

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	api "renovate-operator/api/v1alpha1"
	crdManager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/policy"
	"renovate-operator/internal/utils"
	"renovate-operator/metricStore"

	"github.com/go-logr/logr"
	gitlab "gitlab.com/gitlab-org/api/client-go/v3"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// Reasons of the CredentialsReady condition.
const (
	ReasonReady                    = "Ready"
	ReasonMintingTokenInvalid      = "MintingTokenInvalid"
	ReasonMintingTokenInsufficient = "MintingTokenInsufficient"
	ReasonTargetNotFound           = "TargetNotFound"
	ReasonGitlabRequestFailed      = "GitlabRequestFailed"
)

// tokenLifetimeDays is how long a run's token is valid if it is never revoked.
// GitLab expires tokens at midnight, in UTC for the API and in the instance's
// time zone for git, so one day could end a run that starts late in the day.
const tokenLifetimeDays = 2

// revokeGracePeriod is how long a recorded token is left alone before the
// sweep may revoke it for lack of a running Job: the executor creates a tick's
// Jobs once all of the tick's mints are done, each taking up to mintTimeout.
const revokeGracePeriod = 2 * time.Minute

// acceptTimeout bounds the wait for GitLab to accept a new token everywhere.
const acceptTimeout = 30 * time.Second

// mintTimeout bounds everything it takes to get one run its token, well within
// revokeGracePeriod: the other runs of an executor tick wait for it.
const mintTimeout = time.Minute

// discardTimeout bounds revoking a token no status records, which goes on
// after the caller's context is done.
const discardTimeout = 10 * time.Second

// rateLimitPause is how long a RenovateJob creates no tokens after GitLab
// answered 429 Too Many Requests: GitLab.com counts requests per minute.
const rateLimitPause = time.Minute

// Prepared is a run's token, ready to mount.
type Prepared struct {
	SecretName string
	TokenID    int64
}

// ErrNotReady is returned when a run is asked for while the RenovateJob
// cannot get tokens: its CredentialsReady condition is not True, it is being
// deleted, or GitLab's rate limit was just reached. The run waits.
var ErrNotReady = errors.New("the RenovateJob cannot get GitLab tokens at the moment")

// ErrMintRunning is returned by Finalize while a run of the RenovateJob is
// getting its token.
var ErrMintRunning = errors.New("a run of the RenovateJob is getting its GitLab token")

// Minter is everything the operator does with GitLab tokens.
type Minter interface {
	// Preflight checks the minting token, looks up the IDs of the groups and
	// projects the spec names and records the CredentialsReady condition and
	// status. raw is the RenovateJob as stored, effective the one with its
	// template merged in. Called on every reconcile: for a job that no longer
	// uses runTokens.gitlab, it drops the condition and status once its
	// tokens are ended.
	Preflight(ctx context.Context, raw, effective *api.RenovateJob) error
	// PrepareExecutor creates the token for one run of the project, records
	// it on the RenovateProject and stores it in a new immutable Secret for
	// the Job to mount.
	PrepareExecutor(ctx context.Context, effective *api.RenovateJob, project string) (Prepared, error)
	// PrepareDiscovery does the same for a discovery run, recorded on the
	// RenovateJob.
	PrepareDiscovery(ctx context.Context, effective *api.RenovateJob) (Prepared, error)
	// HandOver makes the Job the owner of its token Secret, so the Secret goes
	// with the Job.
	HandOver(ctx context.Context, secretName string, job *batchv1.Job) error
	// RevokeExecutor revokes the project's recorded token if it is still
	// active and has tokenID: a finished Job only revokes its own token,
	// never a newer run's.
	RevokeExecutor(ctx context.Context, effective *api.RenovateJob, project string, tokenID int64) error
	// RevokeDiscovery does the same for the discovery run's recorded token.
	RevokeDiscovery(ctx context.Context, effective *api.RenovateJob, tokenID int64) error
	// Sweep revokes every recorded token whose run no longer has a running
	// Job, and releases RenovateProjects being deleted. Called on every
	// reconcile of a job that uses runTokens.gitlab.
	Sweep(ctx context.Context, effective *api.RenovateJob) error
	// Finalize ends every token of a RenovateJob that is being deleted or no
	// longer uses runTokens.gitlab, releases its RenovateProjects and
	// removes the job's token finalizer, updating raw. Returns nil once done.
	// Tokens it cannot revoke are abandoned to expire: the job no longer uses
	// runTokens.gitlab, or its minting token is missing, not
	// allowed or rejected by GitLab. While a run of the job is getting its
	// token, it ends nothing and returns ErrMintRunning.
	Finalize(ctx context.Context, raw *api.RenovateJob, effective *api.RenovateJob) error
}

type minter struct {
	client client.Client
	// reader reads past the informer cache, where a write made a moment ago
	// must be seen: see jobLock.
	reader    client.Reader
	policy    policy.Policy
	newClient NewClientFunc
	logger    logr.Logger
	now       func() time.Time
	// acceptInterval is the pause between checks that GitLab accepts a new token.
	acceptInterval time.Duration
	// mintTimeout is the constant, shorter in tests.
	mintTimeout time.Duration
	// locks holds one *sync.RWMutex per RenovateJob: see jobLock.
	locks sync.Map
	// pausedUntil holds the time.Time until which a RenovateJob creates no
	// tokens: see pauseIfRateLimited.
	pausedUntil sync.Map
}

// NewMinter returns the Minter. reader must read past the informer cache, as
// the manager's API reader does. newClient builds the GitLab clients, so tests
// can point them at a fake GitLab.
func NewMinter(c client.Client, reader client.Reader, p policy.Policy, newClient NewClientFunc, logger logr.Logger) Minter {
	return &minter{client: c, reader: reader, policy: p, newClient: newClient, logger: logger, now: time.Now, acceptInterval: time.Second, mintTimeout: mintTimeout}
}

// jobLock returns the RenovateJob's lock that orders its mints against
// Finalize: mints share it, Finalize holds it alone. Without it, a run could
// mint a token after Finalize had revoked the job's tokens, and nothing would
// revoke that one. A mint checks the job still holds its token finalizer once
// it holds the lock, Finalize removes that finalizer before releasing it, and
// both read past the cache, so each sees what the other did.
func (m *minter) jobLock(namespace, name string) *sync.RWMutex {
	lock, _ := m.locks.LoadOrStore(namespace+"/"+name, &sync.RWMutex{})
	return lock.(*sync.RWMutex)
}

// checkMayMint reads the RenovateJob past the cache. It returns ErrNotReady if
// the job is being deleted or is gone, or if Finalize has removed its token
// finalizer since the caller read it.
func (m *minter) checkMayMint(ctx context.Context, job *api.RenovateJob) error {
	current := &api.RenovateJob{}
	err := m.reader.Get(ctx, client.ObjectKeyFromObject(job), current)
	switch {
	case apierrors.IsNotFound(err) || err == nil && !current.DeletionTimestamp.IsZero():
		return fmt.Errorf("%w: it is being deleted", ErrNotReady)
	case err != nil:
		return fmt.Errorf("reading the RenovateJob: %w", err)
	case !controllerutil.ContainsFinalizer(current, api.FinalizerGitlabTokenRevoke):
		return fmt.Errorf("%w: its tokens have been ended", ErrNotReady)
	}
	return nil
}

// gitlabFor returns a client for the job's GitLab that authenticates with token.
func (m *minter) gitlabFor(job *api.RenovateJob, token string) (*gitlab.Client, error) {
	gl, err := m.newClient(endpointOf(job), token)
	if err != nil {
		return nil, fmt.Errorf("creating the GitLab client: %w", err)
	}
	return gl, nil
}

// Enabled reports whether the RenovateJob uses runTokens.gitlab.
func Enabled(job *api.RenovateJob) bool {
	return job != nil && job.Spec.RunTokens.Gitlab != nil
}

// Ready reports whether the RenovateJob's CredentialsReady condition is True.
func Ready(job *api.RenovateJob) bool {
	return meta.IsStatusConditionTrue(job.Status.Conditions, api.ConditionCredentialsReady)
}

func endpointOf(job *api.RenovateJob) string {
	_, endpoint := utils.GetPlatformAndEndpoint(job.Spec.Provider)
	return endpoint
}

// mintingClient returns a client for the job's GitLab that authenticates with
// the minting token. The endpoint is checked against the policy before the
// token is read, so the token is only ever sent to an allowed host.
func (m *minter) mintingClient(ctx context.Context, job *api.RenovateJob) (*gitlab.Client, error) {
	if err := m.policy.ValidateDestination(endpointOf(job), "spec.provider.endpoint"); err != nil {
		metricStore.IncPolicyDenial(ctx, "destination")
		return nil, err
	}
	token, err := m.mintingToken(ctx, job)
	if err != nil {
		return nil, err
	}
	return m.gitlabFor(job, token)
}

// errSecretNotRead is a failure to read the minting token's Secret.
var errSecretNotRead = errors.New("reading the minting token Secret")

// mintingToken reads the minting token live from its Secret.
func (m *minter) mintingToken(ctx context.Context, job *api.RenovateJob) (string, error) {
	cfg := job.Spec.RunTokens.Gitlab
	secret := &corev1.Secret{}
	if err := m.client.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: cfg.SecretName}, secret); err != nil {
		return "", fmt.Errorf("%w %s: %w", errSecretNotRead, cfg.SecretName, err)
	}
	if err := m.policy.ValidateReferencedSecret(secret); err != nil {
		metricStore.IncPolicyDenial(ctx, "secret_ref")
		return "", err
	}
	value := strings.TrimSpace(string(secret.Data[cfg.TokenSecretKey]))
	if value == "" {
		return "", fmt.Errorf("the minting token Secret %s has no value at key %s", cfg.SecretName, cfg.TokenSecretKey)
	}
	return value, nil
}

// ---- Preflight ----

func (m *minter) Preflight(ctx context.Context, raw, effective *api.RenovateJob) error {
	cfg := effective.Spec.RunTokens.Gitlab
	if cfg == nil {
		return m.forget(ctx, raw)
	}
	endpoint := endpointOf(effective)

	clearCache := raw.Annotations[api.TriggerGitlabResolveAnnotationKey] == "true"

	gl, err := m.mintingClient(ctx, effective)
	if err != nil {
		return m.record(ctx, raw, ReasonMintingTokenInvalid, err.Error(), nil, nil, clearCache)
	}
	self, _, err := gl.PersonalAccessTokens.GetSinglePersonalAccessToken(gitlab.WithContext(ctx))
	switch {
	case gitlab.HasStatusCode(err, http.StatusUnauthorized):
		return m.record(ctx, raw, ReasonMintingTokenInvalid,
			"GitLab rejects the minting token in Secret "+cfg.SecretName+": it is expired, revoked or wrong", nil, nil, clearCache)
	case gitlab.HasStatusCode(err, http.StatusBadRequest), gitlab.HasStatusCode(err, http.StatusForbidden):
		// 403: a fine-grained token without read_personal_access_token.
		// 400: not a personal access token.
		return m.record(ctx, raw, ReasonMintingTokenInvalid,
			"GitLab refuses the minting token in Secret "+cfg.SecretName+": "+m.failure(raw, err), nil, nil, clearCache)
	case err != nil:
		return m.record(ctx, raw, ReasonGitlabRequestFailed, "checking the minting token: "+m.failure(raw, err), nil, nil, clearCache)
	case self.Revoked || !self.Active:
		return m.record(ctx, raw, ReasonMintingTokenInvalid,
			fmt.Sprintf("the minting token %q (id %d) is revoked or expired", self.Name, self.ID), self, nil, clearCache)
	}

	// IDs cached with another minting token or endpoint are stale.
	var cached *api.GitlabResolvedTargets
	if st := raw.Status.RunTokens.Gitlab; st != nil && st.Resolved != nil && !clearCache &&
		st.Resolved.MintingTokenID == self.ID && st.Resolved.Endpoint == endpoint {
		cached = st.Resolved
	}
	if st := raw.Status.RunTokens.Gitlab; st != nil && st.MintingToken != nil && st.MintingToken.ID != self.ID {
		m.logger.Info("the minting token changed, forgetting what was derived from the old one",
			"renovateJob", raw.Name, "namespace", raw.Namespace, "oldTokenID", st.MintingToken.ID, "newTokenID", self.ID,
			"oldUserID", st.MintingToken.UserID, "newUserID", self.UserID)
	}
	resolved, notFound, lookupErr := m.resolve(ctx, gl, cfg, cached)
	resolved.MintingTokenID = self.ID
	resolved.Endpoint = endpoint
	if lookupErr != nil {
		return m.record(ctx, raw, ReasonGitlabRequestFailed, "looking up groups and projects: "+m.failure(raw, lookupErr), self, resolved, clearCache)
	}
	if len(notFound) > 0 {
		return m.record(ctx, raw, ReasonTargetNotFound,
			"the bot cannot see these groups or projects, or they do not exist: "+strings.Join(notFound, ", "), self, resolved, clearCache)
	}

	// Check the minting token can hand out what runs will ask for. The
	// project ID does not change which permissions are asked for.
	ids := IDs{Groups: resolved.Groups, Projects: resolved.Projects}
	executor, err := ExecutorScopes(cfg, 1, ids, self)
	if err != nil {
		return m.record(ctx, raw, ReasonTargetNotFound, err.Error(), self, resolved, clearCache)
	}
	discovery, err := DiscoveryScopes(cfg, ids, self)
	if err != nil {
		return m.record(ctx, raw, ReasonTargetNotFound, err.Error(), self, resolved, clearCache)
	}
	if missing := MissingPermissions(self, [][]*gitlab.GranularScopeOptions{executor, discovery}); len(missing) > 0 {
		return m.record(ctx, raw, ReasonMintingTokenInsufficient,
			"the minting token cannot hand out: "+strings.Join(missing, ", "), self, resolved, clearCache)
	}
	msg := fmt.Sprintf("the minting token %q (id %d) of GitLab user %d can create every token the runs need", self.Name, self.ID, self.UserID)
	return m.record(ctx, raw, ReasonReady, msg, self, resolved, clearCache)
}

// failure logs a failed GitLab request and describes it for the
// CredentialsReady condition, without what changes from one attempt to the
// next, such as a connection's port or a proxy's request ID: every change of
// the condition starts another reconcile, which would try again at once.
func (m *minter) failure(job *api.RenovateJob, err error) string {
	m.logger.Error(err, "a GitLab request failed", "renovateJob", job.Name, "namespace", job.Namespace)
	var answer *gitlab.ErrorResponse
	if errors.As(err, &answer) && answer.Response != nil && answer.Response.Request != nil {
		return fmt.Sprintf("%s %s: GitLab answered %s", answer.Response.Request.Method, answer.Response.Request.URL, answer.Response.Status)
	}
	var call *url.Error
	if errors.As(err, &call) {
		return fmt.Sprintf("%s %s: no answer from GitLab, the operator's log has the error", strings.ToUpper(call.Op), call.URL)
	}
	return "the operator's log has the error"
}

// forget drops the condition and status of a job that no longer uses
// runTokens.gitlab, and its projects' token records, once Finalize has
// ended its tokens.
func (m *minter) forget(ctx context.Context, raw *api.RenovateJob) error {
	if raw.Status.RunTokens.Gitlab == nil && meta.FindStatusCondition(raw.Status.Conditions, api.ConditionCredentialsReady) == nil {
		return nil
	}
	if st := raw.Status.RunTokens.Gitlab; st != nil && st.DiscoveryToken.Active() {
		// Wait until Finalize has ended it.
		return nil
	}
	// The projects' records go too, once every token is ended. The job's goes
	// last, so a failure here is retried.
	projects := &api.RenovateProjectList{}
	if err := m.reader.List(ctx, projects, client.InNamespace(raw.Namespace),
		client.MatchingLabels{api.LabelRenovateJob: raw.Name}); err != nil {
		return fmt.Errorf("listing RenovateProjects: %w", err)
	}
	for i := range projects.Items {
		if projects.Items[i].Status.ExecutorToken.Active() {
			// Wait until Finalize has ended it.
			return nil
		}
	}
	for i := range projects.Items {
		if err := m.clearExecutorToken(ctx, client.ObjectKeyFromObject(&projects.Items[i])); err != nil {
			return fmt.Errorf("clearing the token record of %s: %w", projects.Items[i].Name, err)
		}
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		job := &api.RenovateJob{}
		if err := m.client.Get(ctx, client.ObjectKeyFromObject(raw), job); err != nil {
			return client.IgnoreNotFound(err)
		}
		meta.RemoveStatusCondition(&job.Status.Conditions, api.ConditionCredentialsReady)
		job.Status.RunTokens.Gitlab = nil
		return m.client.Status().Update(ctx, job)
	})
}

// resolve looks up every group and project the spec names, reusing cached
// IDs. Entries the spec no longer names are dropped. notFound lists refs
// GitLab does not show the minting token.
func (m *minter) resolve(ctx context.Context, gl *gitlab.Client, cfg *api.GitlabRunTokens, cached *api.GitlabResolvedTargets) (*api.GitlabResolvedTargets, []string, error) {
	var groups, projects []api.GitlabRef
	if cfg.Read != nil {
		groups = append(groups, cfg.Read.Groups...)
		projects = append(projects, cfg.Read.Projects...)
	}
	out := &api.GitlabResolvedTargets{}
	var notFound []string
	lookup := func(refs []api.GitlabRef, isGroup bool) (map[string]int64, error) {
		result := map[string]int64{}
		var old map[string]int64
		if cached != nil {
			old = cached.Projects
			if isGroup {
				old = cached.Groups
			}
		}
		for _, r := range refs {
			key := r.String()
			if _, done := result[key]; done {
				continue
			}
			if id, ok := old[key]; ok {
				result[key] = id
				continue
			}
			var id int64
			var err error
			if isGroup {
				var g *gitlab.Group
				// API v4 embeds the group's projects unless told not to. The
				// option goes away in API v5, which drops the projects.
				opt := &gitlab.GetGroupOptions{WithProjects: new(false)} //nolint:staticcheck
				if g, _, err = gl.Groups.GetGroup(key, opt, gitlab.WithContext(ctx)); err == nil {
					id = g.ID
				}
			} else {
				var p *gitlab.Project
				if p, _, err = gl.Projects.GetProject(key, nil, gitlab.WithContext(ctx)); err == nil {
					id = p.ID
				}
			}
			switch {
			case errors.Is(err, gitlab.ErrNotFound):
				kind := "project "
				if isGroup {
					kind = "group "
				}
				notFound = append(notFound, kind+key)
			case err != nil:
				return result, err
			default:
				result[key] = id
			}
		}
		return result, nil
	}
	var err error
	out.Groups, err = lookup(groups, true)
	if err == nil {
		out.Projects, err = lookup(projects, false)
	}
	// Empty as nil, as status reads back, so an unchanged answer is not
	// written again.
	if len(out.Groups) == 0 {
		out.Groups = nil
	}
	if len(out.Projects) == 0 {
		out.Projects = nil
	}
	if err != nil {
		return out, nil, err
	}
	sort.Strings(notFound)
	return out, notFound, nil
}

// record writes the CredentialsReady condition and the minting token status,
// only when something changed, and removes a handled resolve trigger.
func (m *minter) record(ctx context.Context, raw *api.RenovateJob, reason, message string, self *gitlab.PersonalAccessToken, resolved *api.GitlabResolvedTargets, clearedCache bool) error {
	status := metav1.ConditionFalse
	if reason == ReasonReady {
		status = metav1.ConditionTrue
	}
	key := client.ObjectKeyFromObject(raw)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		job := &api.RenovateJob{}
		if err := m.client.Get(ctx, key, job); err != nil {
			return err
		}
		before := job.Status.RunTokens.Gitlab.DeepCopy()
		changed := meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
			Type:               api.ConditionCredentialsReady,
			Status:             status,
			Reason:             reason,
			Message:            message,
			ObservedGeneration: job.Generation,
		})
		if job.Status.RunTokens.Gitlab == nil {
			job.Status.RunTokens.Gitlab = &api.GitlabRunTokensStatus{}
		}
		st := job.Status.RunTokens.Gitlab
		if self != nil {
			next := &api.GitlabMintingTokenStatus{ID: self.ID, UserID: self.UserID, Name: self.Name}
			if self.ExpiresAt != nil {
				next.ExpiresAt = self.ExpiresAt.String()
			}
			st.MintingToken = next
		}
		if resolved != nil {
			st.Resolved = resolved
		} else if clearedCache {
			st.Resolved = nil
		}
		if !changed && reflect.DeepEqual(before, job.Status.RunTokens.Gitlab) {
			return nil
		}
		if changed {
			m.logger.Info("GitLab credentials changed state", "renovateJob", job.Name, "namespace", job.Namespace,
				"status", status, "reason", reason, "message", message)
		}
		return m.client.Status().Update(ctx, job)
	})
	if err != nil {
		return fmt.Errorf("recording the CredentialsReady condition: %w", err)
	}
	if clearedCache {
		if err := crdManager.RemoveAnnotation(ctx, m.client, raw, api.TriggerGitlabResolveAnnotationKey); err != nil {
			return fmt.Errorf("removing the %s trigger: %w", api.TriggerGitlabResolveAnnotationKey, err)
		}
	}
	return nil
}

// ---- Minting ----

// lockToMint takes the RenovateJob's lock for a mint and checks the job may
// mint. The caller calls unlock once the token is recorded.
func (m *minter) lockToMint(ctx context.Context, effective *api.RenovateJob) (unlock func(), err error) {
	if !Ready(effective) {
		return nil, fmt.Errorf("%w: its CredentialsReady condition is not True", ErrNotReady)
	}
	if until, ok := m.pausedUntil.Load(client.ObjectKeyFromObject(effective)); ok && m.now().Before(until.(time.Time)) {
		return nil, fmt.Errorf("%w: GitLab's rate limit was reached", ErrNotReady)
	}
	lock := m.jobLock(effective.Namespace, effective.Name)
	lock.RLock()
	if err := m.checkMayMint(ctx, effective); err != nil {
		lock.RUnlock()
		return nil, err
	}
	return lock.RUnlock, nil
}

func rateLimited(err error) bool {
	return gitlab.HasStatusCode(err, http.StatusTooManyRequests)
}

// pauseIfRateLimited turns a mint's 429 into ErrNotReady, so the run waits
// instead of failing, and pauses the job's mints: waiting runs are tried again
// on every executor tick, which would keep the limit reached.
func (m *minter) pauseIfRateLimited(job *api.RenovateJob, err error) error {
	if !rateLimited(err) {
		return err
	}
	m.pausedUntil.Store(client.ObjectKeyFromObject(job), m.now().Add(rateLimitPause))
	return fmt.Errorf("%w: %w", ErrNotReady, err)
}

// checkedMinting returns the minting client and token, if the token is the
// one Preflight last checked, and the IDs Preflight looked up with it. A
// token put in the Secret since must pass Preflight first.
func (m *minter) checkedMinting(ctx context.Context, effective *api.RenovateJob) (*gitlab.Client, *gitlab.PersonalAccessToken, IDs, error) {
	gl, err := m.mintingClient(ctx, effective)
	if err != nil {
		return nil, nil, IDs{}, err
	}
	self, _, err := gl.PersonalAccessTokens.GetSinglePersonalAccessToken(gitlab.WithContext(ctx))
	if err != nil {
		return nil, nil, IDs{}, fmt.Errorf("checking the minting token: %w", err)
	}
	st := effective.Status.RunTokens.Gitlab
	if st == nil || st.Resolved == nil || st.Resolved.MintingTokenID != self.ID {
		return nil, nil, IDs{}, fmt.Errorf("%w: the minting token changed since it was last checked", ErrNotReady)
	}
	return gl, self, IDs{Groups: st.Resolved.Groups, Projects: st.Resolved.Projects}, nil
}

func tokenName(job *api.RenovateJob, run string) string {
	name := fmt.Sprintf("renovate:%s/%s:%s", job.Namespace, job.Name, run)
	if len(name) > 255 {
		name = name[:255]
	}
	return name
}

// expiresAt is the expiry date of a token minted now.
func (m *minter) expiresAt() gitlab.ISOTime {
	return gitlab.ISOTime(m.now().UTC().AddDate(0, 0, tokenLifetimeDays))
}

// stamp is the time now, as status records it.
func (m *minter) stamp() *metav1.Time {
	now := metav1.NewTime(m.now().UTC().Truncate(time.Second))
	return &now
}

// issued is the record of a token just created with scopes.
func (m *minter) issued(created *gitlab.PersonalAccessToken, scopes []*gitlab.GranularScopeOptions) *api.GitlabIssuedToken {
	return &api.GitlabIssuedToken{ID: created.ID, MintedAt: m.stamp(), ExpiresAt: m.expiresAt().String(), Scopes: ToStatus(scopes)}
}

// mint creates a token with the minting client and waits until GitLab accepts
// it. On a failed wait it revokes the token again.
func (m *minter) mint(ctx context.Context, job *api.RenovateJob, minting *gitlab.Client, name string, scopes []*gitlab.GranularScopeOptions) (*gitlab.PersonalAccessToken, error) {
	created, _, err := minting.Users.CreatePersonalAccessTokenForCurrentUser(&gitlab.CreatePersonalAccessTokenForCurrentUserOptions{
		Name:           new(name),
		Description:    new("Created by renovate-operator for one Renovate run and revoked when the run ends."),
		ExpiresAt:      new(m.expiresAt()),
		GranularScopes: scopes,
	}, gitlab.WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("creating the token: %w", err)
	}
	if created.ID == 0 {
		return nil, errors.New("GitLab created no token")
	}
	if created.Token == "" {
		m.discard(ctx, minting, created.ID)
		return nil, errors.New("GitLab did not return the token it created")
	}
	if err := m.waitAccepted(ctx, job, created.Token); err != nil {
		m.discard(ctx, minting, created.ID)
		return nil, err
	}
	return created, nil
}

// discard revokes a token that no status records, so nothing else would. It
// goes on when ctx is done, so a mint cut short by the operator stopping still
// revokes the token it created.
func (m *minter) discard(ctx context.Context, gl *gitlab.Client, id int64) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discardTimeout)
	defer cancel()
	if _, err := m.revokeID(ctx, gl, id); err != nil {
		m.logger.Error(err, "failed to revoke an unrecorded token; it expires on its own", "tokenID", id)
	}
}

// waitAccepted waits until GitLab has accepted a new token on several
// requests in a row: right after creation some of GitLab's nodes still
// answer 401 for a few seconds.
func (m *minter) waitAccepted(ctx context.Context, job *api.RenovateJob, token string) error {
	gl, err := m.gitlabFor(job, token)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, acceptTimeout)
	defer cancel()
	inARow := 0
	for inARow < 3 {
		_, _, err := gl.Users.CurrentUser(gitlab.WithContext(ctx))
		switch {
		case err == nil:
			inARow++
		case rateLimited(err):
			return fmt.Errorf("checking the new token: %w", err)
		default:
			inARow = 0
		}
		if inARow == 3 {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("GitLab did not accept the new token within %s", acceptTimeout)
		case <-time.After(m.acceptInterval):
		}
	}
	return nil
}

// revokeID revokes a token. It reports abandoned when the token belongs to
// another GitLab user, the bot of an earlier minting token: no token of this
// bot can revoke it, so it can only expire. A 403 is an error to retry: the
// minting token lacks the permission to revoke, which can be added.
func (m *minter) revokeID(ctx context.Context, minting *gitlab.Client, id int64) (abandoned bool, err error) {
	_, err = minting.PersonalAccessTokens.RevokePersonalAccessTokenByID(id, gitlab.WithContext(ctx))
	switch {
	case errors.Is(err, gitlab.ErrNotFound):
		// Already revoked or expired.
		return false, nil
	case gitlab.HasStatusCode(err, http.StatusBadRequest):
		// GitLab answers 400 "Not permitted to revoke" for another user's token.
		m.logger.Info("GitLab does not let the minting token revoke this token, so it expires on its own; it likely belongs to the bot of an earlier minting token",
			"tokenID", id, "detail", err.Error())
		return true, nil
	}
	return false, err
}

// gitlabAnswered reports whether err carries GitLab's answer. Without one,
// GitLab is unreachable or the minting token unusable, so every further call
// would fail the same way, each perhaps only after the client's timeout.
func gitlabAnswered(err error) bool {
	var resp *gitlab.ErrorResponse
	return errors.As(err, &resp)
}

// revokeWith returns the client to revoke tokens with, or nil when they can
// only be abandoned to expire. It is asked only for a token that needs
// revoking, so one that has expired ends without a usable minting token.
type revokeWith func() (*gitlab.Client, error)

// revokeWithMinting revokes with the job's minting token, read once.
func (m *minter) revokeWithMinting(ctx context.Context, job *api.RenovateJob) revokeWith {
	return sync.OnceValues(func() (*gitlab.Client, error) { return m.mintingClient(ctx, job) })
}

// end ends a recorded token: the client of with revokes it, and without one it
// is abandoned to expire on its own. It is also abandoned when it is another
// user's, see revokeID. A token GitLab has certainly expired is not sent: with
// an unusable minting token, revoking it would fail for ever.
func (m *minter) end(ctx context.Context, with revokeWith, job *api.RenovateJob, rec *api.GitlabIssuedToken) (abandoned bool, err error) {
	if m.expired(rec) {
		return false, nil
	}
	gl, err := with()
	if err != nil {
		return false, err
	}
	if gl == nil {
		m.logger.Info("cannot revoke this token, it expires on its own",
			"renovateJob", job.Name, "namespace", job.Namespace, "tokenID", rec.ID, "expiresAt", rec.ExpiresAt)
		return true, nil
	}
	return m.revokeID(ctx, gl, rec.ID)
}

// expired reports whether GitLab has certainly expired a recorded token: a
// day after its expiry date, whatever the time zone of the GitLab instance.
func (m *minter) expired(rec *api.GitlabIssuedToken) bool {
	day, err := time.Parse(time.DateOnly, rec.ExpiresAt)
	return err == nil && m.now().After(day.AddDate(0, 0, 1))
}

// needingGitlabLast sorts the projects whose token GitLab must revoke last, so
// an unusable minting token or a GitLab that does not answer holds up only
// those.
func (m *minter) needingGitlabLast(projects []*api.RenovateProject) {
	needs := func(rp *api.RenovateProject) int {
		if rec := rp.Status.ExecutorToken; rec.Active() && !m.expired(rec) {
			return 1
		}
		return 0
	}
	slices.SortStableFunc(projects, func(a, b *api.RenovateProject) int { return needs(a) - needs(b) })
}

// tokenSecret creates the immutable Secret holding a run's token, owned by
// owner until the Job takes it over.
func (m *minter) tokenSecret(ctx context.Context, job *api.RenovateJob, owner metav1.OwnerReference, jobType, project, token string, tokenID int64) (string, error) {
	labels := map[string]string{
		api.LabelAppManagedBy: api.LabelValueManagedBy,
		api.LabelAppComponent: api.LabelValueComponentGitlabToken,
		api.LabelRenovateJob:  job.Name,
		api.LabelJobType:      jobType,
	}
	if project != "" {
		labels[api.LabelProject] = utils.KubernetesCompatibleProjectName(project)
	}
	immutable := true
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            utils.GitlabTokenSecretName(job.Name, tokenID),
			Namespace:       job.Namespace,
			Labels:          labels,
			OwnerReferences: []metav1.OwnerReference{owner},
		},
		Immutable: &immutable,
		Data:      map[string][]byte{"RENOVATE_TOKEN": []byte(token)},
	}
	if err := m.client.Create(ctx, secret); err != nil {
		return "", fmt.Errorf("creating the token Secret: %w", err)
	}
	return secret.Name, nil
}

func ownerRef(apiVersion, kind, name string, uid types.UID) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name, UID: uid}
}

func (m *minter) PrepareExecutor(ctx context.Context, effective *api.RenovateJob, project string) (_ Prepared, err error) {
	cfg := effective.Spec.RunTokens.Gitlab
	if cfg == nil {
		return Prepared{}, nil
	}
	defer func() { err = m.pauseIfRateLimited(effective, err) }()
	ctx, cancel := context.WithTimeout(ctx, m.mintTimeout)
	defer cancel()
	unlock, err := m.lockToMint(ctx, effective)
	if err != nil {
		return Prepared{}, err
	}
	defer unlock()
	rpKey := client.ObjectKey{Namespace: effective.Namespace, Name: utils.RenovateProjectCRDName(effective.Name, project)}
	rp := &api.RenovateProject{}
	if err := m.client.Get(ctx, rpKey, rp); err != nil {
		return Prepared{}, fmt.Errorf("getting RenovateProject for %s: %w", project, err)
	}
	if !rp.DeletionTimestamp.IsZero() {
		return Prepared{}, fmt.Errorf("the RenovateProject %s is being deleted", rp.Name)
	}

	gl, self, ids, err := m.checkedMinting(ctx, effective)
	if errors.Is(err, ErrNotReady) {
		return Prepared{}, err
	}
	if err != nil {
		return Prepared{}, m.recordExecutorError(ctx, rpKey, err)
	}

	// A token left from an earlier run is stale: its run is over.
	if rp.Status.ExecutorToken.Active() {
		abandoned, err := m.revokeID(ctx, gl, rp.Status.ExecutorToken.ID)
		if err != nil {
			return Prepared{}, m.recordExecutorError(ctx, rpKey, fmt.Errorf("revoking the previous run's token: %w", err))
		}
		m.markRevoked(ctx, rpKey, rp.Status.ExecutorToken.ID, abandoned)
	}

	// Hold the RenovateProject until its tokens are revoked.
	if !controllerutil.ContainsFinalizer(rp, api.FinalizerGitlabTokenRevoke) {
		if err := m.patchFinalizers(ctx, rp, func(o client.Object) bool {
			return controllerutil.AddFinalizer(o, api.FinalizerGitlabTokenRevoke)
		}); err != nil {
			return Prepared{}, m.recordExecutorError(ctx, rpKey, fmt.Errorf("adding the token finalizer: %w", err))
		}
	}

	// Always look the project up by path: an ID cached across runs could point
	// at another project after a move.
	found, _, err := gl.Projects.GetProject(project, nil, gitlab.WithContext(ctx))
	if err != nil {
		return Prepared{}, m.recordExecutorError(ctx, rpKey, fmt.Errorf("looking up project %s: %w", project, err))
	}
	if !strings.EqualFold(found.PathWithNamespace, project) {
		return Prepared{}, m.recordExecutorError(ctx, rpKey, fmt.Errorf("project %s resolves to %s; refusing to mint for another project", project, found.PathWithNamespace))
	}

	// Fails only for a group or project not looked up yet: the run waits.
	scopes, err := ExecutorScopes(cfg, found.ID, ids, self)
	if err != nil {
		return Prepared{}, err
	}
	created, err := m.mint(ctx, effective, gl, tokenName(effective, project), scopes)
	if err != nil {
		return Prepared{}, m.recordExecutorError(ctx, rpKey, err)
	}

	// Record the token before anything else exists, so it can be revoked
	// whatever happens next.
	if err := m.setExecutorToken(ctx, rpKey, m.issued(created, scopes)); err != nil {
		m.discard(ctx, gl, created.ID)
		return Prepared{}, fmt.Errorf("recording the token: %w", err)
	}
	secretName, err := m.tokenSecret(ctx, effective,
		ownerRef(api.GroupVersion.String(), "RenovateProject", rp.Name, rp.UID),
		string(crdManager.ExecutorJobType), project, created.Token, created.ID)
	if err != nil {
		if abandoned, revokeErr := m.revokeID(ctx, gl, created.ID); revokeErr != nil {
			m.logger.Error(revokeErr, "failed to revoke a token whose Secret could not be created; the sweep retries", "tokenID", created.ID)
		} else {
			m.markRevoked(ctx, rpKey, created.ID, abandoned)
		}
		return Prepared{}, m.recordExecutorError(ctx, rpKey, err)
	}
	return Prepared{SecretName: secretName, TokenID: created.ID}, nil
}

func (m *minter) PrepareDiscovery(ctx context.Context, effective *api.RenovateJob) (_ Prepared, err error) {
	cfg := effective.Spec.RunTokens.Gitlab
	if cfg == nil {
		return Prepared{}, nil
	}
	defer func() { err = m.pauseIfRateLimited(effective, err) }()
	ctx, cancel := context.WithTimeout(ctx, m.mintTimeout)
	defer cancel()
	unlock, err := m.lockToMint(ctx, effective)
	if err != nil {
		return Prepared{}, err
	}
	defer unlock()
	gl, self, ids, err := m.checkedMinting(ctx, effective)
	if err != nil {
		return Prepared{}, err
	}
	if st := effective.Status.RunTokens.Gitlab; st.DiscoveryToken.Active() {
		if _, err := m.revokeID(ctx, gl, st.DiscoveryToken.ID); err != nil {
			return Prepared{}, fmt.Errorf("revoking the previous discovery token: %w", err)
		}
	}
	scopes, err := DiscoveryScopes(cfg, ids, self)
	if err != nil {
		return Prepared{}, err
	}
	created, err := m.mint(ctx, effective, gl, tokenName(effective, "discovery"), scopes)
	if err != nil {
		return Prepared{}, err
	}
	rec := m.issued(created, scopes)
	if err := m.recordDiscoveryToken(ctx, client.ObjectKeyFromObject(effective), rec); err != nil {
		m.discard(ctx, gl, created.ID)
		return Prepared{}, fmt.Errorf("recording the discovery token: %w", err)
	}
	secretName, err := m.tokenSecret(ctx, effective,
		ownerRef(api.GroupVersion.String(), "RenovateJob", effective.Name, effective.UID),
		string(crdManager.DiscoveryJobType), "", created.Token, created.ID)
	if err != nil {
		if abandoned, revokeErr := m.revokeID(ctx, gl, created.ID); revokeErr != nil {
			m.logger.Error(revokeErr, "failed to revoke a token whose Secret could not be created; the sweep retries", "tokenID", created.ID)
		} else if markErr := m.markDiscoveryRevoked(ctx, effective, created.ID, abandoned); markErr != nil {
			m.logger.Error(markErr, "failed to record a revoked token", "tokenID", created.ID)
		}
		return Prepared{}, err
	}
	return Prepared{SecretName: secretName, TokenID: created.ID}, nil
}

func (m *minter) HandOver(ctx context.Context, secretName string, job *batchv1.Job) error {
	if secretName == "" {
		return nil
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		secret := &corev1.Secret{}
		if err := m.client.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: secretName}, secret); err != nil {
			return err
		}
		// Metadata stays writable on an immutable Secret; only data is frozen.
		secret.OwnerReferences = []metav1.OwnerReference{ownerRef(batchv1.SchemeGroupVersion.String(), "Job", job.Name, job.UID)}
		return m.client.Update(ctx, secret)
	})
}

// ---- Status writes ----

func (m *minter) setExecutorToken(ctx context.Context, key client.ObjectKey, rec *api.GitlabIssuedToken) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		rp := &api.RenovateProject{}
		if err := m.client.Get(ctx, key, rp); err != nil {
			return err
		}
		rp.Status.ExecutorToken = rec.DeepCopy()
		return m.client.Status().Update(ctx, rp)
	})
}

// clearExecutorToken drops a RenovateProject's token record.
func (m *minter) clearExecutorToken(ctx context.Context, key client.ObjectKey) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		rp := &api.RenovateProject{}
		if err := m.client.Get(ctx, key, rp); err != nil {
			return client.IgnoreNotFound(err)
		}
		if rp.Status.ExecutorToken == nil {
			return nil
		}
		rp.Status.ExecutorToken = nil
		return m.client.Status().Update(ctx, rp)
	})
}

// recordDiscoveryToken records a discovery run's new token, unless Finalize
// has ended the job's tokens since. jobLock does not tell: discovery can be
// started from the UI of another operator replica than the one that finalizes.
// The update fails if the job changed since it was read, so either Finalize
// sees the token or this sees that the finalizer is gone.
func (m *minter) recordDiscoveryToken(ctx context.Context, key client.ObjectKey, rec *api.GitlabIssuedToken) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		job := &api.RenovateJob{}
		if err := m.reader.Get(ctx, key, job); err != nil {
			return err
		}
		if !controllerutil.ContainsFinalizer(job, api.FinalizerGitlabTokenRevoke) {
			return fmt.Errorf("%w: its tokens have been ended", ErrNotReady)
		}
		if job.Status.RunTokens.Gitlab == nil {
			job.Status.RunTokens.Gitlab = &api.GitlabRunTokensStatus{}
		}
		job.Status.RunTokens.Gitlab.DiscoveryToken = rec
		return m.client.Status().Update(ctx, job)
	})
}

// recordExecutorError keeps a failed mint visible on the project. An active
// token's record keeps its token and gets the error. It goes on after ctx is
// done, as when the mint ran out of time.
func (m *minter) recordExecutorError(ctx context.Context, key client.ObjectKey, cause error) error {
	if rateLimited(cause) {
		return cause // the run waits instead of failing
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discardTimeout)
	defer cancel()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		rp := &api.RenovateProject{}
		if err := m.client.Get(ctx, key, rp); err != nil {
			return err
		}
		if rp.Status.ExecutorToken.Active() {
			rp.Status.ExecutorToken.Error = cause.Error()
		} else {
			rp.Status.ExecutorToken = &api.GitlabIssuedToken{MintedAt: m.stamp(), Error: cause.Error()}
		}
		return m.client.Status().Update(ctx, rp)
	})
	if err != nil {
		m.logger.Error(err, "failed to record a token error", "renovateProject", key.Name)
	}
	return cause
}

// markRevoked records that a project's token is revoked, or abandoned when it
// could not be.
func (m *minter) markRevoked(ctx context.Context, key client.ObjectKey, tokenID int64, abandoned bool) {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		// Past the cache: a cache that does not show the token yet would
		// leave its record active.
		rp := &api.RenovateProject{}
		if err := m.reader.Get(ctx, key, rp); err != nil {
			return client.IgnoreNotFound(err)
		}
		if !rp.Status.ExecutorToken.Active() || rp.Status.ExecutorToken.ID != tokenID {
			return nil
		}
		if abandoned {
			rp.Status.ExecutorToken.AbandonedAt = m.stamp()
		} else {
			rp.Status.ExecutorToken.RevokedAt = m.stamp()
		}
		return m.client.Status().Update(ctx, rp)
	})
	if err != nil {
		m.logger.Error(err, "failed to record a revoked token", "renovateProject", key.Name, "tokenID", tokenID)
	}
}

// markDiscoveryRevoked records that the discovery token is revoked, or
// abandoned when it could not be.
func (m *minter) markDiscoveryRevoked(ctx context.Context, job *api.RenovateJob, tokenID int64, abandoned bool) error {
	return m.updateJobStatus(ctx, job, func(st *api.GitlabRunTokensStatus) {
		if !st.DiscoveryToken.Active() || st.DiscoveryToken.ID != tokenID {
			return
		}
		if abandoned {
			st.DiscoveryToken.AbandonedAt = m.stamp()
		} else {
			st.DiscoveryToken.RevokedAt = m.stamp()
		}
	})
}

func (m *minter) updateJobStatus(ctx context.Context, job *api.RenovateJob, mutate func(st *api.GitlabRunTokensStatus)) error {
	key := client.ObjectKeyFromObject(job)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		raw := &api.RenovateJob{}
		if err := m.client.Get(ctx, key, raw); err != nil {
			return err
		}
		if raw.Status.RunTokens.Gitlab == nil {
			raw.Status.RunTokens.Gitlab = &api.GitlabRunTokensStatus{}
		}
		mutate(raw.Status.RunTokens.Gitlab)
		return m.client.Status().Update(ctx, raw)
	})
}

// deleteSecret deletes the Secret of the token with the given ID, if it was
// created.
func (m *minter) deleteSecret(ctx context.Context, job *api.RenovateJob, tokenID int64) {
	name := utils.GitlabTokenSecretName(job.Name, tokenID)
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: job.Namespace, Name: name}}
	if err := m.client.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
		m.logger.Error(err, "failed to delete a revoked token's Secret; it goes with its Job", "secret", name)
	}
}

// ---- Revocation ----

func (m *minter) RevokeExecutor(ctx context.Context, effective *api.RenovateJob, project string, tokenID int64) error {
	if effective.Spec.RunTokens.Gitlab == nil {
		return nil
	}
	key := client.ObjectKey{Namespace: effective.Namespace, Name: utils.RenovateProjectCRDName(effective.Name, project)}
	rp := &api.RenovateProject{}
	if err := m.client.Get(ctx, key, rp); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !rp.Status.ExecutorToken.Active() || rp.Status.ExecutorToken.ID != tokenID {
		return nil
	}
	return m.revokeProject(ctx, m.revokeWithMinting(ctx, effective), effective, rp)
}

// revokeProject ends a RenovateProject's recorded token, see end.
func (m *minter) revokeProject(ctx context.Context, with revokeWith, job *api.RenovateJob, rp *api.RenovateProject) error {
	rec := rp.Status.ExecutorToken
	if !rec.Active() {
		return nil
	}
	abandoned, err := m.end(ctx, with, job, rec)
	if err != nil {
		return fmt.Errorf("revoking token %d of %s: %w", rec.ID, rp.Spec.Project, err)
	}
	m.markRevoked(ctx, client.ObjectKeyFromObject(rp), rec.ID, abandoned)
	m.deleteSecret(ctx, job, rec.ID)
	return nil
}

func (m *minter) RevokeDiscovery(ctx context.Context, effective *api.RenovateJob, tokenID int64) error {
	if effective.Spec.RunTokens.Gitlab == nil {
		return nil
	}
	return m.revokeDiscovery(ctx, m.revokeWithMinting(ctx, effective), effective, tokenID)
}

// revokeDiscovery ends the discovery run's recorded token, see end; with a
// tokenID other than zero, only if it is that token. It reads the record past
// the cache: Finalize must see a token recorded a moment ago.
func (m *minter) revokeDiscovery(ctx context.Context, with revokeWith, job *api.RenovateJob, tokenID int64) error {
	raw := &api.RenovateJob{}
	if err := m.reader.Get(ctx, client.ObjectKeyFromObject(job), raw); err != nil {
		return client.IgnoreNotFound(err)
	}
	st := raw.Status.RunTokens.Gitlab
	if st == nil || !st.DiscoveryToken.Active() || (tokenID != 0 && st.DiscoveryToken.ID != tokenID) {
		return nil
	}
	rec := st.DiscoveryToken
	abandoned, err := m.end(ctx, with, job, rec)
	if err != nil {
		return fmt.Errorf("revoking the discovery token %d: %w", rec.ID, err)
	}
	if err := m.markDiscoveryRevoked(ctx, job, rec.ID, abandoned); err != nil {
		return fmt.Errorf("recording the discovery token %d ended: %w", rec.ID, err)
	}
	m.deleteSecret(ctx, job, rec.ID)
	return nil
}

func jobRunning(j *batchv1.Job) bool {
	for _, c := range j.Status.Conditions {
		if (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) && c.Status == corev1.ConditionTrue {
			return false
		}
	}
	return j.DeletionTimestamp.IsZero()
}

func (m *minter) pastGrace(t *metav1.Time) bool {
	return t == nil || m.now().Sub(t.Time) > revokeGracePeriod
}

func (m *minter) Sweep(ctx context.Context, effective *api.RenovateJob) error {
	projects := &api.RenovateProjectList{}
	if err := m.client.List(ctx, projects, client.InNamespace(effective.Namespace),
		client.MatchingLabels{api.LabelRenovateJob: effective.Name}); err != nil {
		return fmt.Errorf("listing RenovateProjects: %w", err)
	}
	jobs, err := crdManager.GetJobsByLabel(ctx, m.client, crdManager.JobSelector{
		Namespace: effective.Namespace, RenovateJobName: effective.Name, JobType: crdManager.ExecutorJobType,
	})
	if err != nil {
		return fmt.Errorf("listing executor Jobs: %w", err)
	}
	running := map[string]bool{}
	for i := range jobs {
		if jobRunning(&jobs[i]) {
			running[jobs[i].Annotations[api.ProjectAnnotationKey]] = true
		}
	}

	// A RenovateProject being deleted is released once it has no active token.
	var due []*api.RenovateProject
	var errs []error
	for i := range projects.Items {
		rp := &projects.Items[i]
		deleting := !rp.DeletionTimestamp.IsZero()
		rec := rp.Status.ExecutorToken
		switch {
		case rec.Active() && (deleting || (!running[rp.Spec.Project] && m.pastGrace(rec.MintedAt))):
			due = append(due, rp)
		case deleting:
			errs = append(errs, m.release(ctx, effective, rp))
		}
	}
	var discoveryID int64
	if st := effective.Status.RunTokens.Gitlab; st != nil && st.DiscoveryToken.Active() && m.pastGrace(st.DiscoveryToken.MintedAt) {
		discoveryJobs, err := crdManager.GetJobsByLabel(ctx, m.client, crdManager.JobSelector{
			Namespace: effective.Namespace, RenovateJobName: effective.Name, JobType: crdManager.DiscoveryJobType,
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("listing discovery Jobs: %w", err))
		} else if !slices.ContainsFunc(discoveryJobs, func(j batchv1.Job) bool { return jobRunning(&j) }) {
			discoveryID = st.DiscoveryToken.ID
		}
	}

	with := m.revokeWithMinting(ctx, effective)
	m.needingGitlabLast(due)
	for _, rp := range due {
		if err := m.revokeProject(ctx, with, effective, rp); err != nil {
			errs = append(errs, err)
			if !gitlabAnswered(err) {
				return errors.Join(errs...)
			}
			continue
		}
		if !rp.DeletionTimestamp.IsZero() {
			errs = append(errs, m.release(ctx, effective, rp))
		}
	}
	if discoveryID != 0 {
		// This token only: the one checked above, not a newer run's.
		errs = append(errs, m.revokeDiscovery(ctx, with, effective, discoveryID))
	}
	return errors.Join(errs...)
}

// release removes the token finalizer of a RenovateProject whose token is
// ended. That lets a project being deleted go; one that discovery has found
// again meanwhile is then created anew.
func (m *minter) release(ctx context.Context, job *api.RenovateJob, rp *api.RenovateProject) error {
	if !controllerutil.ContainsFinalizer(rp, api.FinalizerGitlabTokenRevoke) {
		return nil
	}
	if err := m.patchFinalizers(ctx, rp, func(o client.Object) bool {
		return controllerutil.RemoveFinalizer(o, api.FinalizerGitlabTokenRevoke)
	}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("removing the token finalizer from %s: %w", rp.Name, err)
	}
	if !job.DeletionTimestamp.IsZero() || rp.Annotations[api.RediscoveredAnnotationKey] != "true" {
		return nil
	}
	return crdManager.CreateRenovateProject(ctx, m.client, job, rp.Spec.Project)
}

// patchFinalizers applies change to obj's finalizers with an optimistic lock,
// rereading obj past the cache after a conflict. A merge patch replaces the
// whole list, so without the lock it would drop a finalizer another controller
// added since obj was read.
func (m *minter) patchFinalizers(ctx context.Context, obj client.Object, change func(client.Object) bool) error {
	reread := false
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if reread {
			if err := m.reader.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
				return err
			}
		}
		reread = true
		patch := client.MergeFromWithOptions(obj.DeepCopyObject().(client.Object), client.MergeFromWithOptimisticLock{})
		if !change(obj) {
			return nil
		}
		return m.client.Patch(ctx, obj, patch)
	})
}

func (m *minter) Finalize(ctx context.Context, raw *api.RenovateJob, effective *api.RenovateJob) error {
	if !controllerutil.ContainsFinalizer(raw, api.FinalizerGitlabTokenRevoke) {
		return nil
	}
	// Skip instead of waiting for a mint under way: the reconciler retries
	// shortly, while waiting would stall its only worker, and every other job
	// with it, for as long as GitLab takes to accept the new token. No new
	// mints start once the job is being deleted or no longer uses
	// runTokens.gitlab, so the lock comes free.
	lock := m.jobLock(raw.Namespace, raw.Name)
	if !lock.TryLock() {
		return ErrMintRunning
	}
	defer lock.Unlock()
	job := effective
	if job == nil {
		job = raw
	}
	with := sync.OnceValues(func() (*gitlab.Client, error) { return m.revoker(ctx, job) })
	// Read past the cache, to see a token a mint recorded a moment ago.
	projects := &api.RenovateProjectList{}
	if err := m.reader.List(ctx, projects, client.InNamespace(raw.Namespace),
		client.MatchingLabels{api.LabelRenovateJob: raw.Name}); err != nil {
		return fmt.Errorf("listing RenovateProjects: %w", err)
	}
	held := make([]*api.RenovateProject, len(projects.Items))
	for i := range projects.Items {
		held[i] = &projects.Items[i]
	}
	m.needingGitlabLast(held)
	var errs []error
	for _, rp := range held {
		if err := m.revokeProject(ctx, with, job, rp); err != nil {
			errs = append(errs, err)
			if !gitlabAnswered(err) {
				return errors.Join(errs...)
			}
			continue
		}
		errs = append(errs, m.release(ctx, job, rp))
	}
	errs = append(errs, m.revokeDiscovery(ctx, with, job, 0))
	if err := errors.Join(errs...); err != nil {
		return err
	}
	// Still under the lock: a mint that starts after this finds the
	// finalizer gone and refuses, see checkMayMint. Another replica may have
	// recorded a discovery token meanwhile, see recordDiscoveryToken.
	if err := m.reader.Get(ctx, client.ObjectKeyFromObject(raw), raw); err != nil {
		return client.IgnoreNotFound(err)
	}
	minted := false
	err := m.patchFinalizers(ctx, raw, func(o client.Object) bool {
		st := raw.Status.RunTokens.Gitlab
		minted = st != nil && st.DiscoveryToken.Active()
		return !minted && controllerutil.RemoveFinalizer(o, api.FinalizerGitlabTokenRevoke)
	})
	switch {
	case err != nil && !apierrors.IsNotFound(err):
		return fmt.Errorf("removing the token finalizer from %s: %w", raw.Name, err)
	case minted:
		return ErrMintRunning
	}
	return nil
}

// revoker returns the client Finalize revokes the job's tokens with, or nil
// when they can only expire: the job no longer uses runTokens.gitlab,
// or its minting token is unreadable, not allowed or rejected by GitLab. It
// fails only when GitLab does not answer, so a deletion waits for GitLab.
func (m *minter) revoker(ctx context.Context, job *api.RenovateJob) (*gitlab.Client, error) {
	if !Enabled(job) {
		return nil, nil
	}
	gl, err := m.mintingClient(ctx, job)
	if err == nil {
		_, _, err = gl.PersonalAccessTokens.GetSinglePersonalAccessToken(gitlab.WithContext(ctx))
		switch {
		case err == nil, gitlabAnswered(err) && !gitlab.HasStatusCode(err, http.StatusUnauthorized):
			// Only a 401 is GitLab's verdict on the token; revoking shows the rest.
			return gl, nil
		case !gitlabAnswered(err):
			return nil, fmt.Errorf("checking the minting token: %w", err)
		}
	}
	if errors.Is(err, errSecretNotRead) && !apierrors.IsNotFound(err) {
		// The Kubernetes API failed, which says nothing about the token.
		return nil, err
	}
	m.logger.Info("cannot revoke this RenovateJob's GitLab tokens, they expire on their own",
		"renovateJob", job.Name, "namespace", job.Namespace, "reason", err.Error())
	return nil, nil
}
