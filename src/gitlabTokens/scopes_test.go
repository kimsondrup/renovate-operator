package gitlabTokens

import (
	"strings"
	"testing"

	api "renovate-operator/api/v1alpha1"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	gitlab "gitlab.com/gitlab-org/api/client-go/v3"
)

// access is a granular scope's access, written as GitLab spells it.
func access(s string) *gitlab.GranularScopeAccessValue {
	return new(gitlab.GranularScopeAccessValue(s))
}

// The permission sets as the design names them, written out by hand: a
// test that took them from the package's own variables would pass whatever
// those variables held.
var (
	wantRead = []string{
		"download_code", "read_branch", "read_commit", "read_package", "read_project",
		"read_release", "read_repository", "read_repository_tag",
	}
	wantRenovatedProject = []string{
		"create_commit_status", "create_merge_request", "create_work_item", "delete_work_item",
		"download_code", "push_code", "read_branch", "read_commit", "read_merge_request",
		"read_package", "read_project", "read_release", "read_repository", "read_repository_tag",
		"read_work_item", "update_merge_request", "update_work_item",
	}
	wantExecutorUser     = &gitlab.GranularScopeOptions{Access: access("user"), Permissions: []string{"read_user"}}
	wantExecutorInstance = &gitlab.GranularScopeOptions{Access: access("instance"), Permissions: []string{"read_metadata", "read_user"}}
	apiToken             = &gitlab.PersonalAccessToken{Scopes: []string{"api"}}
)

func diffScopes(t *testing.T, got, want []*gitlab.GranularScopeOptions) {
	t.Helper()
	if d := cmp.Diff(want, got, cmpopts.EquateEmpty()); d != "" {
		t.Errorf("granular_scopes sent to GitLab (-want +got):\n%s", d)
	}
}

func TestExecutorScopes(t *testing.T) {
	cases := map[string]struct {
		cfg     *api.GitlabRunTokens
		ids     IDs
		minting *gitlab.PersonalAccessToken
		want    []*gitlab.GranularScopeOptions
	}{
		// Fails if the renovated project loses a write permission or gains
		// one not in the design (merging, say), or if an api minting token
		// stops meaning "read everywhere the bot is".
		"api minting token, defaults": {
			cfg:     &api.GitlabRunTokens{},
			minting: apiToken,
			want: []*gitlab.GranularScopeOptions{
				{Access: access("selected_memberships"), ProjectIDs: []int64{42}, Permissions: wantRenovatedProject},
				{Access: access("all_memberships"), Permissions: wantRead},
				wantExecutorUser,
				wantExecutorInstance,
			},
		},
		// Fails if an empty read falls back to the minting token's reach.
		"read: {} reads only the renovated project": {
			cfg:     &api.GitlabRunTokens{Read: &api.GitlabReadTargets{}},
			minting: apiToken,
			want: []*gitlab.GranularScopeOptions{
				{Access: access("selected_memberships"), ProjectIDs: []int64{42}, Permissions: wantRenovatedProject},
				wantExecutorUser,
				wantExecutorInstance,
			},
		},
		// Fails if a target appears in two entries (GitLab refuses the
		// token), or if read targets get write.
		"merged per target": {
			cfg: &api.GitlabRunTokens{
				RenovatedProject: &api.GitlabRenovatedProject{AdditionalPermissions: []string{"merge_merge_request"}},
				Read: &api.GitlabReadTargets{
					Groups:   []api.GitlabRef{api.NewGitlabRefPath("team-a")},
					Projects: []api.GitlabRef{api.NewGitlabRefID(42), api.NewGitlabRefPath("platform/presets")},
				},
			},
			ids: IDs{Groups: map[string]int64{"team-a": 7}, Projects: map[string]int64{"platform/presets": 9}},
			want: []*gitlab.GranularScopeOptions{
				{Access: access("selected_memberships"), ProjectIDs: []int64{42}, Permissions: []string{
					"create_commit_status", "create_merge_request", "create_work_item", "delete_work_item",
					"download_code", "merge_merge_request", "push_code", "read_branch", "read_commit",
					"read_merge_request", "read_package", "read_project", "read_release", "read_repository",
					"read_repository_tag", "read_work_item", "update_merge_request", "update_work_item",
				}},
				{Access: access("selected_memberships"), GroupIDs: []int64{7}, ProjectIDs: []int64{9}, Permissions: wantRead},
				wantExecutorUser,
				wantExecutorInstance,
			},
		},
		// Fails if a fine-grained minting token limited to some groups is
		// read as "everywhere".
		"fine-grained minting token reads its own targets": {
			cfg: &api.GitlabRunTokens{},
			minting: &gitlab.PersonalAccessToken{Scopes: []string{"granular"}, GranularScopes: []*gitlab.GranularScope{
				{Access: "selected_memberships", GroupID: new(int64(7)), Permissions: []string{"read_project"}},
				{Access: "user", Permissions: []string{"create_personal_access_token"}},
			}},
			want: []*gitlab.GranularScopeOptions{
				{Access: access("selected_memberships"), ProjectIDs: []int64{42}, Permissions: wantRenovatedProject},
				{Access: access("selected_memberships"), GroupIDs: []int64{7}, Permissions: wantRead},
				wantExecutorUser,
				wantExecutorInstance,
			},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := ExecutorScopes(c.cfg, 42, c.ids, c.minting)
			if err != nil {
				t.Fatal(err)
			}
			diffScopes(t, got, c.want)
		})
	}
}

// Fails if discovery gets any write permission, or loses listing the bot's
// projects.
func TestDiscoveryScopes(t *testing.T) {
	got, err := DiscoveryScopes(&api.GitlabRunTokens{}, IDs{}, apiToken)
	if err != nil {
		t.Fatal(err)
	}
	diffScopes(t, got, []*gitlab.GranularScopeOptions{
		{Access: access("all_memberships"), Permissions: wantRead},
		{Access: access("user"), Permissions: []string{"read_project", "read_user"}},
		{Access: access("instance"), Permissions: []string{"read_metadata"}},
	})
}

// Fails if a path that was never looked up is sent anyway, or dropped
// silently, which would leave runs unable to read it.
func TestExecutorScopesUnresolvedPath(t *testing.T) {
	cfg := &api.GitlabRunTokens{Read: &api.GitlabReadTargets{Groups: []api.GitlabRef{api.NewGitlabRefPath("team-a")}}}
	_, err := ExecutorScopes(cfg, 42, IDs{}, apiToken)
	const want = "read.groups: team-a has not been looked up yet"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("got error %v, want one containing %q", err, want)
	}
}

func TestMissingPermissions(t *testing.T) {
	wanted := [][]*gitlab.GranularScopeOptions{{
		{Access: access("selected_memberships"), ProjectIDs: []int64{1}, Permissions: []string{"push_code"}},
		{Access: access("instance"), Permissions: []string{"read_metadata"}},
	}}
	cases := map[string]struct {
		minting *gitlab.PersonalAccessToken
		want    []string
	}{
		// Fails if an api token is asked to prove permissions it has.
		"api token": {&gitlab.PersonalAccessToken{Scopes: []string{"api"}}, nil},
		// Fails if a legacy token without api is taken for a minting token.
		"legacy token without api": {&gitlab.PersonalAccessToken{Scopes: []string{"read_api"}},
			[]string{"the api scope (a legacy token without it cannot create tokens)"}},
		// Fails if all_memberships stops covering selected_memberships, if a
		// missing instance permission goes unnoticed, or if the minting
		// token's own revoke right is not required.
		"fine-grained token": {&gitlab.PersonalAccessToken{Scopes: []string{"granular"}, GranularScopes: []*gitlab.GranularScope{
			{Access: "all_memberships", Permissions: []string{"push_code"}},
			{Access: "user", Permissions: []string{"create_personal_access_token"}},
		}}, []string{"instance: read_metadata", "user: revoke_personal_access_token"}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if d := cmp.Diff(c.want, MissingPermissions(c.minting, wanted)); d != "" {
				t.Errorf("missing permissions (-want +got):\n%s", d)
			}
		})
	}
}
