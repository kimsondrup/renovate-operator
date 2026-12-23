// Package runTokens is what creating a token per Renovate run has in common
// across platforms (spec.runTokens).
package runTokens

import (
	"context"
	"errors"
	"fmt"

	api "renovate-operator/api/v1alpha1"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ErrNotReady is returned when a run is asked for while the RenovateJob
// cannot get tokens. The run waits.
var ErrNotReady = errors.New("the RenovateJob cannot get tokens for its runs at the moment")

// Prepared is a run's token, ready to mount.
type Prepared struct {
	SecretName string
	// TokenID identifies the token among the job's tokens; zero for none.
	TokenID int64
}

// Minter creates and revokes the tokens of runs on one platform.
type Minter interface {
	// PrepareExecutor creates the token for one run of the project and stores
	// it in a new immutable Secret for the Job to mount.
	PrepareExecutor(ctx context.Context, effective *api.RenovateJob, project string) (Prepared, error)
	// PrepareDiscovery does the same for a discovery run.
	PrepareDiscovery(ctx context.Context, effective *api.RenovateJob) (Prepared, error)
	// HandOver makes the Job the owner of its token Secret, so the Secret goes
	// with the Job.
	HandOver(ctx context.Context, secretName string, job *batchv1.Job) error
	// RevokeExecutor revokes the token with tokenID that a run of the project
	// had, never a newer run's.
	RevokeExecutor(ctx context.Context, effective *api.RenovateJob, project string, tokenID int64) error
	// RevokeDiscovery does the same for a discovery run's token.
	RevokeDiscovery(ctx context.Context, effective *api.RenovateJob, tokenID int64) error
}

// Enabled reports whether the RenovateJob's runs get their own tokens.
func Enabled(job *api.RenovateJob) bool {
	return job != nil && (job.Spec.RunTokens.Gitlab != nil || job.Spec.RunTokens.Github != nil)
}

// Ready reports whether runs of the RenovateJob can get their tokens. Only
// GitLab's credentials are checked before a run.
func Ready(job *api.RenovateJob) bool {
	return job.Spec.RunTokens.Gitlab == nil || meta.IsStatusConditionTrue(job.Status.Conditions, api.ConditionCredentialsReady)
}

// ByPlatform is the Minter that hands each RenovateJob to its platform's.
type ByPlatform struct {
	Client client.Client
	Gitlab Minter
	Github Minter
}

func (b ByPlatform) of(job *api.RenovateJob) (Minter, error) {
	switch {
	case job.Spec.RunTokens.Gitlab != nil:
		return b.Gitlab, nil
	case job.Spec.RunTokens.Github != nil:
		return b.Github, nil
	}
	return nil, errors.New("the RenovateJob does not set spec.runTokens")
}

func (b ByPlatform) PrepareExecutor(ctx context.Context, job *api.RenovateJob, project string) (Prepared, error) {
	m, err := b.of(job)
	if err != nil {
		return Prepared{}, err
	}
	return m.PrepareExecutor(ctx, job, project)
}

func (b ByPlatform) PrepareDiscovery(ctx context.Context, job *api.RenovateJob) (Prepared, error) {
	m, err := b.of(job)
	if err != nil {
		return Prepared{}, err
	}
	return m.PrepareDiscovery(ctx, job)
}

func (b ByPlatform) RevokeExecutor(ctx context.Context, job *api.RenovateJob, project string, tokenID int64) error {
	m, err := b.of(job)
	if err != nil {
		return err
	}
	return m.RevokeExecutor(ctx, job, project, tokenID)
}

func (b ByPlatform) RevokeDiscovery(ctx context.Context, job *api.RenovateJob, tokenID int64) error {
	m, err := b.of(job)
	if err != nil {
		return err
	}
	return m.RevokeDiscovery(ctx, job, tokenID)
}

func (b ByPlatform) HandOver(ctx context.Context, secretName string, job *batchv1.Job) error {
	return HandOver(ctx, b.Client, secretName, job)
}

// CreateSecret creates secret, which holds a run's token, as an immutable
// Secret owned by owner until the Job takes it over.
func CreateSecret(ctx context.Context, c client.Client, secret *corev1.Secret, owner metav1.OwnerReference) error {
	secret.Immutable = new(true)
	secret.OwnerReferences = []metav1.OwnerReference{owner}
	if err := c.Create(ctx, secret); err != nil {
		return fmt.Errorf("creating the token Secret: %w", err)
	}
	return nil
}

// HandOver makes the Job the owner of its token Secret.
func HandOver(ctx context.Context, c client.Client, secretName string, job *batchv1.Job) error {
	if secretName == "" {
		return nil
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		secret := &corev1.Secret{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: job.Namespace, Name: secretName}, secret); err != nil {
			return err
		}
		// Metadata stays writable on an immutable Secret; only data is frozen.
		secret.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: batchv1.SchemeGroupVersion.String(), Kind: "Job", Name: job.Name, UID: job.UID,
		}}
		return c.Update(ctx, secret)
	})
}
