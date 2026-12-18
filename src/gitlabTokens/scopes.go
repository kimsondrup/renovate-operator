package gitlabTokens

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	api "renovate-operator/api/v1alpha1"

	gitlab "gitlab.com/gitlab-org/api/client-go/v3"
)

const (
	accessSelected = gitlab.GranularScopeAccessSelectedMemberships
	accessAll      = gitlab.GranularScopeAccessAllMemberships
	accessUser     = gitlab.GranularScopeAccessUser
	accessInstance = gitlab.GranularScopeAccessInstance
)

// RenovatedProjectPermissions is what Renovate needs on the project a run
// renovates, besides ReadPermissions: push branches, open and update merge
// requests (labels, assignees and reviewers travel in their body), set commit
// statuses, and write the dependency dashboard and its comments, which GitLab
// counts as work items. Deleting a comment is part of Renovate's normal flow,
// and a branch fails without it. Renovate's merge call needs
// merge_merge_request, but a git push is checked against the bot's role and
// branch protection only: a Maintainer bot's run can push to, or auto-merge
// into, a protected default branch with push_code alone.
var RenovatedProjectPermissions = []string{
	"push_code",
	"create_commit_status",
	"read_merge_request",
	"create_merge_request",
	"update_merge_request",
	"read_work_item",
	"create_work_item",
	"update_work_item",
	"delete_work_item",
}

// ReadPermissions is what a run may do where it only reads: fetch presets,
// files, tags, releases, packages and commits of other projects, as GitLab
// datasources, CI includes and changelogs do with the platform token.
var ReadPermissions = []string{
	"read_project",
	"read_repository",
	"download_code",
	"read_branch",
	"read_commit",
	"read_repository_tag",
	"read_release",
	"read_package",
}

// ExecutorUserPermissions and ExecutorInstancePermissions let Renovate
// identify its bot user and GitLab's version, and look up assignees and
// reviewers by username (GET /users, an instance-level read).
var (
	ExecutorUserPermissions     = []string{"read_user"}
	ExecutorInstancePermissions = []string{"read_metadata", "read_user"}
)

// DiscoveryUserPermissions and DiscoveryInstancePermissions let the discovery
// run list the bot's projects. It also gets the executors' read reach, so a
// global config that extends a preset can load it.
var (
	DiscoveryUserPermissions     = []string{"read_project", "read_user"}
	DiscoveryInstancePermissions = []string{"read_metadata"}
)

// MintingUserPermissions is what a fine-grained minting token needs, besides
// every permission it hands out: create and revoke the bot's tokens.
var MintingUserPermissions = []string{"create_personal_access_token", "revoke_personal_access_token"}

type targetKind int

const (
	groupTarget targetKind = iota
	projectTarget
)

type target struct {
	kind targetKind
	id   int64
}

// scopeSet collects permissions per GitLab access type and, for
// selected_memberships, per target. GitLab allows each target once per
// token, so permissions for the same target are merged.
type scopeSet struct {
	selected map[target]map[string]struct{}
	byAccess map[gitlab.GranularScopeAccessValue]map[string]struct{}
}

func newScopeSet() *scopeSet {
	return &scopeSet{
		selected: map[target]map[string]struct{}{},
		byAccess: map[gitlab.GranularScopeAccessValue]map[string]struct{}{},
	}
}

func addAll(set map[string]struct{}, perms []string) {
	for _, p := range perms {
		set[p] = struct{}{}
	}
}

func (s *scopeSet) addTarget(t target, perms []string) {
	if s.selected[t] == nil {
		s.selected[t] = map[string]struct{}{}
	}
	addAll(s.selected[t], perms)
}

func (s *scopeSet) addAccess(access gitlab.GranularScopeAccessValue, perms []string) {
	if s.byAccess[access] == nil {
		s.byAccess[access] = map[string]struct{}{}
	}
	addAll(s.byAccess[access], perms)
}

func sortedKeys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// options renders the set as GitLab's granular_scopes, in a stable order:
// selected_memberships entries first, one per distinct permission set, then
// the other access types.
func (s *scopeSet) options() []*gitlab.GranularScopeOptions {
	type entry struct {
		perms    []string
		groups   []int64
		projects []int64
	}
	byPerms := map[string]*entry{}
	var keys []string
	for t, set := range s.selected {
		perms := sortedKeys(set)
		key := strings.Join(perms, ",")
		e := byPerms[key]
		if e == nil {
			e = &entry{perms: perms}
			byPerms[key] = e
			keys = append(keys, key)
		}
		if t.kind == groupTarget {
			e.groups = append(e.groups, t.id)
		} else {
			e.projects = append(e.projects, t.id)
		}
	}
	sort.Strings(keys)
	var out []*gitlab.GranularScopeOptions
	for _, k := range keys {
		e := byPerms[k]
		slices.Sort(e.groups)
		slices.Sort(e.projects)
		out = append(out, &gitlab.GranularScopeOptions{
			Access:      new(accessSelected),
			Permissions: e.perms,
			GroupIDs:    e.groups,
			ProjectIDs:  e.projects,
		})
	}
	// Renovated project first: it is the entry people look for.
	sort.SliceStable(out, func(i, j int) bool { return len(out[i].Permissions) > len(out[j].Permissions) })
	for _, access := range []gitlab.GranularScopeAccessValue{accessAll, accessUser, accessInstance} {
		if set := s.byAccess[access]; len(set) > 0 {
			out = append(out, &gitlab.GranularScopeOptions{Access: new(access), Permissions: sortedKeys(set)})
		}
	}
	return out
}

// accessOf is the access of a granular scope, or "" when it has none.
func accessOf(o *gitlab.GranularScopeOptions) gitlab.GranularScopeAccessValue {
	if o == nil || o.Access == nil {
		return ""
	}
	return *o.Access
}

// fineGrained reports whether GitLab describes the token as fine-grained:
// only those carry granular_scopes.
func fineGrained(t *gitlab.PersonalAccessToken) bool {
	return t != nil && len(t.GranularScopes) > 0
}

// IDs maps the refs the spec writes (an ID's digits or a full path) to GitLab
// IDs. Built from the status cache by the caller.
type IDs struct {
	Groups   map[string]int64
	Projects map[string]int64
}

func (ids IDs) resolve(refs []api.GitlabRef, groups bool) ([]int64, error) {
	m := ids.Projects
	if groups {
		m = ids.Groups
	}
	out := make([]int64, 0, len(refs))
	for _, r := range refs {
		if id, ok := r.ID(); ok {
			out = append(out, id)
			continue
		}
		id, ok := m[r.String()]
		if !ok {
			return nil, fmt.Errorf("%s has not been looked up yet: %w", r.String(), ErrNotReady)
		}
		out = append(out, id)
	}
	return out, nil
}

// ExecutorScopes is the granular_scopes of the token for one run that
// renovates the project with the given ID.
func ExecutorScopes(cfg *api.GitlabRunTokens, projectID int64, ids IDs, minting *gitlab.PersonalAccessToken) ([]*gitlab.GranularScopeOptions, error) {
	s := newScopeSet()

	write := append(slices.Clone(ReadPermissions), RenovatedProjectPermissions...)
	if cfg.RenovatedProject != nil {
		write = append(write, cfg.RenovatedProject.AdditionalPermissions...)
	}
	s.addTarget(target{projectTarget, projectID}, write)

	if err := addReadReach(s, cfg, ids, minting); err != nil {
		return nil, err
	}

	s.addAccess(accessUser, ExecutorUserPermissions)
	s.addAccess(accessInstance, ExecutorInstancePermissions)
	return s.options(), nil
}

// addReadReach grants ReadPermissions on the read targets, or where the
// minting token reaches when read is unset.
func addReadReach(s *scopeSet, cfg *api.GitlabRunTokens, ids IDs, minting *gitlab.PersonalAccessToken) error {
	if cfg.Read == nil {
		addMintingReach(s, minting)
		return nil
	}
	groups, err := ids.resolve(cfg.Read.Groups, true)
	if err != nil {
		return fmt.Errorf("read.groups: %w", err)
	}
	projects, err := ids.resolve(cfg.Read.Projects, false)
	if err != nil {
		return fmt.Errorf("read.projects: %w", err)
	}
	for _, g := range groups {
		s.addTarget(target{groupTarget, g}, ReadPermissions)
	}
	for _, p := range projects {
		s.addTarget(target{projectTarget, p}, ReadPermissions)
	}
	return nil
}

// addMintingReach grants read where the minting token reaches: everywhere the
// bot is a member for a legacy token or one with all_memberships, otherwise
// the minting token's own targets.
func addMintingReach(s *scopeSet, minting *gitlab.PersonalAccessToken) {
	if !fineGrained(minting) {
		s.addAccess(accessAll, ReadPermissions)
		return
	}
	for _, g := range minting.GranularScopes {
		if g != nil && g.Access == accessAll {
			s.addAccess(accessAll, ReadPermissions)
			return
		}
	}
	for _, g := range minting.GranularScopes {
		if g == nil || g.Access != accessSelected {
			continue
		}
		if g.GroupID != nil {
			s.addTarget(target{groupTarget, *g.GroupID}, ReadPermissions)
		}
		if g.ProjectID != nil {
			s.addTarget(target{projectTarget, *g.ProjectID}, ReadPermissions)
		}
	}
}

// DiscoveryScopes is the granular_scopes of a discovery run's token.
func DiscoveryScopes(cfg *api.GitlabRunTokens, ids IDs, minting *gitlab.PersonalAccessToken) ([]*gitlab.GranularScopeOptions, error) {
	s := newScopeSet()
	if err := addReadReach(s, cfg, ids, minting); err != nil {
		return nil, err
	}
	s.addAccess(accessUser, DiscoveryUserPermissions)
	s.addAccess(accessInstance, DiscoveryInstancePermissions)
	return s.options(), nil
}

// MissingPermissions lists what the minting token cannot hand out, as
// "access: permission", for the scopes jobs will ask for. A legacy token with
// the api scope covers everything. A fine-grained token must hold each
// permission under a matching access type; which groups and projects it
// covers is left to GitLab, which refuses a mint beyond them.
func MissingPermissions(minting *gitlab.PersonalAccessToken, wanted [][]*gitlab.GranularScopeOptions) []string {
	if !fineGrained(minting) {
		if slices.Contains(minting.Scopes, "api") {
			return nil
		}
		return []string{"the api scope (a legacy token without it cannot create tokens)"}
	}
	// selected_memberships and all_memberships both reach memberships.
	kindOf := func(access gitlab.GranularScopeAccessValue) string {
		if access == accessSelected || access == accessAll {
			return "memberships"
		}
		return string(access)
	}
	have := map[string]map[string]struct{}{}
	for _, g := range minting.GranularScopes {
		if g == nil {
			continue
		}
		kind := kindOf(g.Access)
		if have[kind] == nil {
			have[kind] = map[string]struct{}{}
		}
		addAll(have[kind], g.Permissions)
	}
	missing := map[string]struct{}{}
	need := func(access gitlab.GranularScopeAccessValue, perms []string) {
		for _, p := range perms {
			if _, ok := have[kindOf(access)][p]; !ok {
				missing[string(access)+": "+p] = struct{}{}
			}
		}
	}
	need(accessUser, MintingUserPermissions)
	for _, scopes := range wanted {
		for _, o := range scopes {
			need(accessOf(o), o.Permissions)
		}
	}
	return sortedKeys(missing)
}

// ToStatus renders sent scopes for status.
func ToStatus(scopes []*gitlab.GranularScopeOptions) []api.GitlabSentScope {
	out := make([]api.GitlabSentScope, 0, len(scopes))
	for _, o := range scopes {
		out = append(out, api.GitlabSentScope{
			Access:      string(accessOf(o)),
			Permissions: slices.Clone(o.Permissions),
			GroupIDs:    slices.Clone(o.GroupIDs),
			ProjectIDs:  slices.Clone(o.ProjectIDs),
		})
	}
	return out
}
