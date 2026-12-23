package v1alpha1

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RunTokens configures the tokens the operator creates per run, under a key
// per platform.
// +kubebuilder:validation:MinProperties=1
type RunTokens struct {
	// GitLab fine-grained personal access tokens. Each executor run's token can
	// change only the project that run renovates.
	// +optional
	Gitlab *GitlabRunTokens `json:"gitlab,omitempty"`
	// Installation tokens of the GitHub App in githubAppReference. Each executor
	// run's token reaches only the repository that run renovates.
	// +optional
	Github *GithubRunTokens `json:"github,omitempty"`
}

// GithubRunTokens makes the operator create an installation token of the
// GitHub App for every Renovate run, instead of giving every run a token for
// all of the App's repositories. An executor run's token has the App's
// permissions, on the repository that run renovates only.
type GithubRunTokens struct {
	// Which other repositories the runs may read, for example shared presets,
	// through a second token that can only read. Unset: every repository the App
	// is installed on. Set but empty (read: {}): none.
	// +optional
	Read *GithubReadTargets `json:"read,omitempty"`
}

// GithubReadTargets lists the repositories the runs may read, besides the
// renovated one.
type GithubReadTargets struct {
	// Repositories as owner/name. The owner is the account the App is installed on.
	// +optional
	// +kubebuilder:validation:MaxItems=100
	// +kubebuilder:validation:items:MaxLength=140
	// +kubebuilder:validation:items:Pattern=`^[^/\s]+/[^/\s]+$`
	Repositories []string `json:"repositories,omitempty"`
}

// DeepCopy returns a deep copy of the GithubRunTokens.
func (in *GithubRunTokens) DeepCopy() *GithubRunTokens {
	if in == nil {
		return nil
	}
	out := *in
	if in.Read != nil {
		out.Read = &GithubReadTargets{Repositories: slices.Clone(in.Read.Repositories)}
	}
	return &out
}

// RunTokensStatus is what the operator knows about the tokens it creates per
// run, under a key per platform.
type RunTokensStatus struct {
	// +optional
	Gitlab *GitlabRunTokensStatus `json:"gitlab,omitempty"`
}

// GitlabRunTokens makes the operator create a short-lived GitLab
// fine-grained personal access token for every Renovate run, instead of
// mounting one long-lived token into every pod. Each executor run's token can
// change only the project that run renovates; all tokens belong to the same bot
// user, so Renovate keeps recognising its own merge requests and dashboard.
type GitlabRunTokens struct {
	// Name of a Secret in the RenovateJob's namespace holding the minting
	// token: a token of the bot user that the operator creates and revokes the
	// runs' tokens with. A legacy token needs the api scope; a fine-grained
	// token needs every permission the runs get, plus create_, read_ and
	// revoke_personal_access_token on the bot's account. It is never mounted
	// into a Renovate pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	SecretName string `json:"secretName"`
	// Key in that Secret holding the minting token.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	TokenSecretKey string `json:"tokenSecretKey"`
	// What each executor token may do on the project its run renovates, on top
	// of what Renovate always needs there.
	// +optional
	RenovatedProject *GitlabRenovatedProject `json:"renovatedProject,omitempty"`
	// Where the runs' tokens may read outside the project a run renovates,
	// for example shared presets. Unset: everywhere the minting token reaches.
	// Set but empty (read: {}): nowhere else.
	// +optional
	Read *GitlabReadTargets `json:"read,omitempty"`
}

// GitlabRenovatedProject adds permissions on the project a run renovates.
type GitlabRenovatedProject struct {
	// GitLab permission names added to the built-in set on the renovated
	// project, for example merge_merge_request for automerge.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=128
	// +kubebuilder:validation:items:Pattern=`^[a-z][a-z0-9_]*$`
	AdditionalPermissions []string `json:"additionalPermissions,omitempty"`
}

// GitlabReadTargets lists the groups and projects the runs' tokens may read,
// besides the renovated project. A group includes its subgroups and their
// projects.
type GitlabReadTargets struct {
	// Groups the runs' tokens may read, each with its subgroups and their
	// projects: full paths or IDs.
	// +optional
	// +kubebuilder:validation:MaxItems=100
	Groups []GitlabRef `json:"groups,omitempty"`
	// Projects the runs' tokens may read: full paths or IDs.
	// +optional
	// +kubebuilder:validation:MaxItems=100
	Projects []GitlabRef `json:"projects,omitempty"`
}

// GitlabRef names a GitLab group or project the way GitLab's own API reads an
// :id: a number, or a string of only digits, is the ID; any other string is the
// full path, such as team-a/app-node. Each one is looked up once and its ID
// cached in status.
// +kubebuilder:validation:XIntOrString
// +kubebuilder:validation:Type=""
type GitlabRef struct {
	value string `json:"-"`
	// number records that the value was written as a JSON number, so it is
	// written back the same way.
	number bool `json:"-"`
}

// NewGitlabRefID returns a GitlabRef holding an ID.
func NewGitlabRefID(id int64) GitlabRef {
	return GitlabRef{value: strconv.FormatInt(id, 10), number: true}
}

// NewGitlabRefPath returns a GitlabRef holding a full path.
func NewGitlabRefPath(path string) GitlabRef {
	return GitlabRef{value: path}
}

// String returns the value as written.
func (r GitlabRef) String() string { return r.value }

// ID returns the ID and true when the value is an ID.
func (r GitlabRef) ID() (int64, bool) {
	if !isDigits(r.value) {
		return 0, false
	}
	id, err := strconv.ParseInt(r.value, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

// Validate reports a value that is neither a usable ID nor a full path.
func (r GitlabRef) Validate() error {
	if r.value == "" {
		return fmt.Errorf("must be an ID or a full path, not empty")
	}
	if r.number && !isDigits(r.value) {
		return fmt.Errorf("%s is not a valid GitLab ID: IDs are whole numbers", r.value)
	}
	if isDigits(r.value) {
		if id, ok := r.ID(); !ok || id <= 0 {
			return fmt.Errorf("%q is not a valid GitLab ID", r.value)
		}
		return nil
	}
	if strings.HasPrefix(r.value, "/") || strings.HasSuffix(r.value, "/") || strings.ContainsAny(r.value, " ?#") {
		return fmt.Errorf("%q is not a GitLab ID or full path", r.value)
	}
	return nil
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// UnmarshalJSON accepts a JSON number or string and never fails on a
// well-formed one: a value GitLab would not accept (a fraction, an ID out of
// range) is kept as written and reported by Validate, so one bad entry cannot
// make the RenovateJob undecodable for the whole operator.
func (r *GitlabRef) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) > 0 && data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		*r = GitlabRef{value: s}
		return nil
	}
	var n json.Number
	if err := json.Unmarshal(data, &n); err != nil {
		return fmt.Errorf("a GitLab group or project must be an ID or a full path: %w", err)
	}
	*r = GitlabRef{value: n.String(), number: true}
	return nil
}

// MarshalJSON writes an ID that was a number as a number and everything else as
// a string, so a round trip keeps what the user wrote.
func (r GitlabRef) MarshalJSON() ([]byte, error) {
	if r.number && isDigits(r.value) {
		return []byte(r.value), nil
	}
	return json.Marshal(r.value)
}

// GitlabRunTokensStatus is what the operator knows about the minting
// token and the tokens it created for the RenovateJob.
type GitlabRunTokensStatus struct {
	// The minting token, as GitLab describes it.
	// +optional
	MintingToken *GitlabMintingTokenStatus `json:"mintingToken,omitempty"`
	// IDs of the groups and projects the spec names. Cleared and looked up
	// again when the RenovateJob gets the
	// renovate-operator.mogenius.com/gitlab-resolve annotation.
	// +optional
	Resolved *GitlabResolvedTargets `json:"resolved,omitempty"`
	// The token of the latest discovery run.
	// +optional
	DiscoveryToken *GitlabIssuedToken `json:"discoveryToken,omitempty"`
}

// GitlabMintingTokenStatus describes the minting token as GitLab reports it.
type GitlabMintingTokenStatus struct {
	// GitLab's ID of the token. A different ID means the Secret now holds
	// another token.
	ID int64 `json:"id"`
	// GitLab's ID of the bot user the token belongs to.
	UserID int64 `json:"userId"`
	// The token's name in GitLab.
	// +optional
	Name string `json:"name,omitempty"`
	// The date the token expires, as GitLab reports it. Empty when it never
	// expires.
	// +optional
	ExpiresAt string `json:"expiresAt,omitempty"`
}

// GitlabResolvedTargets caches the IDs of the groups and projects the spec
// names.
type GitlabResolvedTargets struct {
	// The minting token the IDs were looked up with. A different token makes
	// the cache stale, and it is rebuilt.
	MintingTokenID int64 `json:"mintingTokenId"`
	// The GitLab API endpoint the IDs belong to.
	Endpoint string `json:"endpoint"`
	// As written in the spec, full path or ID, to ID.
	// +optional
	Groups map[string]int64 `json:"groups,omitempty"`
	// As written in the spec, full path or ID, to ID.
	// +optional
	Projects map[string]int64 `json:"projects,omitempty"`
}

// GitlabIssuedToken records a token the operator created for one run, so it
// can be revoked whatever happens to the run.
type GitlabIssuedToken struct {
	// GitLab's ID of the token. Zero on a RenovateProject whose latest run
	// did not get a token.
	// +optional
	ID int64 `json:"id,omitempty"`
	// When the token was created, or when creating it failed.
	// +optional
	MintedAt *metav1.Time `json:"mintedAt,omitempty"`
	// The date GitLab expires the token.
	// +optional
	ExpiresAt string `json:"expiresAt,omitempty"`
	// When the operator revoked the token, or found it already gone or
	// expired.
	// +optional
	RevokedAt *metav1.Time `json:"revokedAt,omitempty"`
	// When the operator gave up revoking the token, which expires on its own
	// at expiresAt: GitLab does not let the current minting token revoke it,
	// as it belongs to another GitLab user, or the RenovateJob no longer has a
	// usable minting token.
	// +optional
	AbandonedAt *metav1.Time `json:"abandonedAt,omitempty"`
	// The granular_scopes the token was created with, as sent to GitLab.
	// +optional
	Scopes []GitlabSentScope `json:"scopes,omitempty"`
	// On a RenovateProject: why the latest run did not get a token.
	// +optional
	Error string `json:"error,omitempty"`
}

// Active reports whether the token was created and is neither revoked nor
// given up on.
func (t *GitlabIssuedToken) Active() bool {
	return t != nil && t.ID != 0 && t.RevokedAt == nil && t.AbandonedAt == nil
}

// GitlabSentScope is one granular_scopes entry as sent to GitLab, with IDs.
type GitlabSentScope struct {
	// GitLab's access.
	Access string `json:"access"`
	// GitLab permission names.
	Permissions []string `json:"permissions"`
	// GitLab's group_ids.
	// +optional
	GroupIDs []int64 `json:"groupIds,omitempty"`
	// GitLab's project_ids.
	// +optional
	ProjectIDs []int64 `json:"projectIds,omitempty"`
}

// DeepCopyInto deep copies a GitlabRunTokens into out.
func (in *GitlabRunTokens) DeepCopyInto(out *GitlabRunTokens) {
	*out = *in
	if in.RenovatedProject != nil {
		out.RenovatedProject = &GitlabRenovatedProject{
			AdditionalPermissions: append([]string(nil), in.RenovatedProject.AdditionalPermissions...),
		}
	}
	if in.Read != nil {
		out.Read = &GitlabReadTargets{
			Groups:   append([]GitlabRef(nil), in.Read.Groups...),
			Projects: append([]GitlabRef(nil), in.Read.Projects...),
		}
	}
}

// DeepCopy returns a deep copy of the GitlabRunTokens.
func (in *GitlabRunTokens) DeepCopy() *GitlabRunTokens {
	if in == nil {
		return nil
	}
	out := new(GitlabRunTokens)
	in.DeepCopyInto(out)
	return out
}

// DeepCopy returns a deep copy of the GitlabRunTokensStatus.
func (in *GitlabRunTokensStatus) DeepCopy() *GitlabRunTokensStatus {
	if in == nil {
		return nil
	}
	out := &GitlabRunTokensStatus{}
	if in.MintingToken != nil {
		m := *in.MintingToken
		out.MintingToken = &m
	}
	if in.Resolved != nil {
		r := *in.Resolved
		r.Groups = copyIDMap(in.Resolved.Groups)
		r.Projects = copyIDMap(in.Resolved.Projects)
		out.Resolved = &r
	}
	out.DiscoveryToken = in.DiscoveryToken.DeepCopy()
	return out
}

// DeepCopy returns a deep copy of the GitlabIssuedToken.
func (in *GitlabIssuedToken) DeepCopy() *GitlabIssuedToken {
	if in == nil {
		return nil
	}
	out := *in
	if in.MintedAt != nil {
		out.MintedAt = in.MintedAt.DeepCopy()
	}
	if in.RevokedAt != nil {
		out.RevokedAt = in.RevokedAt.DeepCopy()
	}
	if in.AbandonedAt != nil {
		out.AbandonedAt = in.AbandonedAt.DeepCopy()
	}
	if in.Scopes != nil {
		out.Scopes = make([]GitlabSentScope, len(in.Scopes))
		for i, s := range in.Scopes {
			out.Scopes[i] = GitlabSentScope{
				Access:      s.Access,
				Permissions: append([]string(nil), s.Permissions...),
				GroupIDs:    append([]int64(nil), s.GroupIDs...),
				ProjectIDs:  append([]int64(nil), s.ProjectIDs...),
			}
		}
	}
	return &out
}

func copyIDMap(in map[string]int64) map[string]int64 {
	if in == nil {
		return nil
	}
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// forbiddenPermissionParts mark GitLab permissions a run's token must never
// get: they manage credentials, the secrets of CI/CD and runners, or
// membership, so a run could use them to outlive its token or widen its own
// access.
var forbiddenPermissionParts = []string{
	"_token", "_key", "ssh_certificate", "oauth_application",
	"_secret", "_variable", "secure_file", "_trigger", "_runner",
	"_member", "invitation", "access_request", "group_link", "role_link", "_service_account", "_identity",
	"share_", "create_user", "organization_user", "create_email", "support_pin",
}

// forbiddenPermission reports whether a GitLab permission may not be given to
// a run's token.
func forbiddenPermission(name string) bool {
	for _, part := range forbiddenPermissionParts {
		if strings.Contains(name, part) {
			return true
		}
	}
	return false
}

// Validate reports values the CRD schema cannot check: IDs and paths that GitLab
// would not take, and permissions a run's token must never get.
func (in *GitlabRunTokens) Validate() error {
	checkRefs := func(field string, refs []GitlabRef) error {
		for i, r := range refs {
			if err := r.Validate(); err != nil {
				return fmt.Errorf("%s[%d]: %w", field, i, err)
			}
		}
		return nil
	}
	if in.RenovatedProject != nil {
		for _, p := range in.RenovatedProject.AdditionalPermissions {
			if forbiddenPermission(p) {
				return fmt.Errorf("renovatedProject.additionalPermissions: %s manages credentials, secrets or membership and is never given to a run's token", p)
			}
		}
	}
	if in.Read != nil {
		if err := checkRefs("read.groups", in.Read.Groups); err != nil {
			return err
		}
		if err := checkRefs("read.projects", in.Read.Projects); err != nil {
			return err
		}
	}
	return nil
}
