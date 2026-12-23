// Package githubTokens gives every Renovate run its own installation token of
// a GitHub App (spec.runTokens.github).
//
// GitHub's tokens expire within an hour and only the token itself can revoke
// it, so, unlike gitlabTokens, nothing is recorded: the run's Secret is the
// only copy, and a token whose Secret is gone expires on its own.
package githubTokens

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/github"
	crdManager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/policy"
	"renovate-operator/internal/utils"
	"renovate-operator/runTokens"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Keys of a run's Secret. Both are valid environment variable names, since the
// Secret is mounted with envFrom.
const (
	tokenKey = "RENOVATE_TOKEN"
	// HostRulesKey holds the Renovate config that sends reads of other
	// repositories to the read-only token.
	HostRulesKey = "RUN_HOST_RULES"
)

// mintTimeout bounds getting one run its tokens: the other runs of an executor
// tick wait for it.
const mintTimeout = time.Minute

// discardTimeout bounds revoking tokens that no run gets, which goes on after
// the caller's context is done.
const discardTimeout = 10 * time.Second

type minter struct {
	client     client.Client
	policy     policy.Policy
	httpClient *http.Client
	logger     logr.Logger
}

// NewMinter returns the runTokens.Minter for GitHub.
func NewMinter(c client.Client, p policy.Policy, httpClient *http.Client, logger logr.Logger) runTokens.Minter {
	return &minter{client: c, policy: p, httpClient: httpClient, logger: logger}
}

func (m *minter) PrepareExecutor(ctx context.Context, job *api.RenovateJob, project string) (runTokens.Prepared, error) {
	rp := &api.RenovateProject{}
	if err := m.client.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: utils.RenovateProjectCRDName(job.Name, project)}, rp); err != nil {
		return runTokens.Prepared{}, fmt.Errorf("getting RenovateProject for %s: %w", project, err)
	}
	owner := metav1.OwnerReference{APIVersion: api.GroupVersion.String(), Kind: "RenovateProject", Name: rp.Name, UID: rp.UID}
	return m.prepare(ctx, job, project, owner)
}

func (m *minter) PrepareDiscovery(ctx context.Context, job *api.RenovateJob) (runTokens.Prepared, error) {
	owner := metav1.OwnerReference{APIVersion: api.GroupVersion.String(), Kind: "RenovateJob", Name: job.Name, UID: job.UID}
	return m.prepare(ctx, job, "", owner)
}

// prepare creates the tokens of one run of project, or of a discovery run for
// "", and the Secret holding them.
func (m *minter) prepare(ctx context.Context, job *api.RenovateJob, project string, owner metav1.OwnerReference) (_ runTokens.Prepared, err error) {
	ctx, cancel := context.WithTimeout(ctx, mintTimeout)
	defer cancel()
	appID, installationID, pem, endpoint, err := github.ReadAppCredentials(ctx, m.client, m.policy, job)
	if err != nil {
		return runTokens.Prepared{}, err
	}

	var created []string
	defer func() {
		if err != nil {
			m.discard(ctx, endpoint, created)
		}
	}()
	create := func(scope github.TokenScope) (string, error) {
		answer, err := github.CreateInstallationToken(ctx, m.httpClient, appID, installationID, pem, endpoint, scope)
		if err != nil {
			return "", err
		}
		created = append(created, answer.Token)
		// GitHub takes names without their owner, so the App may be installed
		// on another account that has a repository of the same name.
		if project != "" && scope.Permissions == nil &&
			(len(answer.Repositories) != 1 || !strings.EqualFold(answer.Repositories[0].FullName, project)) {
			return "", fmt.Errorf("the App's installation does not hold %s under that name; not giving its run a token for another repository", project)
		}
		return answer.Token, nil
	}

	read := job.Spec.RunTokens.Github.Read
	var runScope github.TokenScope
	if project != "" {
		runScope.Repositories = []string{nameOf(project)}
	} else {
		runScope.Permissions = discoveryPermissions(read)
	}
	runToken, err := create(runScope)
	if err != nil {
		return runTokens.Prepared{}, fmt.Errorf("creating the token: %w", err)
	}

	hostRules := []byte(github.EmptyHostRulesConfig)
	// Discovery's own token already reads everything when read is unset.
	if needed := read != nil && len(read.Repositories) > 0 || read == nil && project != ""; needed {
		readScope := github.TokenScope{Permissions: github.SharedTokenPermissions}
		if read != nil {
			for _, repository := range read.Repositories {
				readScope.Repositories = append(readScope.Repositories, nameOf(repository))
			}
		}
		readToken, err := create(readScope)
		if err != nil {
			return runTokens.Prepared{}, fmt.Errorf("creating the read-only token: %w", err)
		}
		if hostRules, err = github.BuildRunHostRulesConfig(endpoint, project, runToken, readToken); err != nil {
			return runTokens.Prepared{}, err
		}
	}

	// GitHub gives installation tokens no ID, so the run gets one here.
	id := rand.Int64N(1<<53) + 1
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      utils.GithubTokenSecretName(job.Name, id),
			Namespace: job.Namespace,
			Labels: map[string]string{
				api.LabelAppManagedBy: api.LabelValueManagedBy,
				api.LabelAppComponent: api.LabelValueComponentGithubToken,
				api.LabelRenovateJob:  job.Name,
				api.LabelJobType:      string(crdManager.DiscoveryJobType),
			},
		},
		Data: map[string][]byte{tokenKey: []byte(runToken), HostRulesKey: hostRules},
	}
	if project != "" {
		secret.Labels[api.LabelJobType] = string(crdManager.ExecutorJobType)
		secret.Labels[api.LabelProject] = utils.KubernetesCompatibleProjectName(project)
	}
	if err := runTokens.CreateSecret(ctx, m.client, secret, owner); err != nil {
		return runTokens.Prepared{}, err
	}
	return runTokens.Prepared{SecretName: secret.Name, TokenID: id}, nil
}

// discoveryPermissions lets a discovery run list every repository, and read
// their files unless read narrows that.
func discoveryPermissions(read *api.GithubReadTargets) map[string]string {
	if read == nil {
		return github.SharedTokenPermissions
	}
	return map[string]string{"metadata": "read"}
}

// nameOf returns the name in owner/name.
func nameOf(repository string) string {
	return repository[strings.LastIndex(repository, "/")+1:]
}

func (m *minter) discard(ctx context.Context, endpoint string, tokens []string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discardTimeout)
	defer cancel()
	for _, token := range tokens {
		if err := github.RevokeInstallationToken(ctx, m.httpClient, endpoint, token); err != nil {
			m.logger.Error(err, "failed to revoke an unused token; it expires within an hour")
		}
	}
}

func (m *minter) HandOver(ctx context.Context, secretName string, job *batchv1.Job) error {
	return runTokens.HandOver(ctx, m.client, secretName, job)
}

func (m *minter) RevokeExecutor(ctx context.Context, job *api.RenovateJob, _ string, tokenID int64) error {
	return m.revoke(ctx, job, tokenID)
}

func (m *minter) RevokeDiscovery(ctx context.Context, job *api.RenovateJob, tokenID int64) error {
	return m.revoke(ctx, job, tokenID)
}

// revoke revokes the tokens in a run's Secret and deletes it. A Secret that is
// gone took the only copies with it. If a token cannot be revoked, the Secret
// stays until its Job goes; the token expires before that matters.
func (m *minter) revoke(ctx context.Context, job *api.RenovateJob, tokenID int64) error {
	secret := &corev1.Secret{}
	if err := m.client.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: utils.GithubTokenSecretName(job.Name, tokenID)}, secret); err != nil {
		return client.IgnoreNotFound(err)
	}
	inRules, err := github.TokensIn(secret.Data[HostRulesKey])
	if err != nil {
		return err
	}
	_, endpoint := utils.GetPlatformAndEndpoint(job.Spec.Provider)
	revoked := map[string]bool{}
	var errs []error
	for _, token := range append([]string{string(secret.Data[tokenKey])}, inRules...) {
		if revoked[token] {
			continue
		}
		revoked[token] = true
		if err := github.RevokeInstallationToken(ctx, m.httpClient, endpoint, token); err != nil {
			errs = append(errs, fmt.Errorf("revoking a run's token: %w", err))
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return client.IgnoreNotFound(m.client.Delete(ctx, secret))
}
