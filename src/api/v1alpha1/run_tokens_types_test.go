package v1alpha1

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestGitlabRefJSON(t *testing.T) {
	var refs []GitlabRef
	in := `["team-a/app",12345678,"123456789",99999999999,1.5]`
	if err := json.Unmarshal([]byte(in), &refs); err != nil {
		t.Fatalf("decoding must never fail on a number or string: %v", err)
	}
	cases := []struct {
		id    int64
		isID  bool
		path  string
		valid bool
	}{
		{path: "team-a/app", valid: true},
		{id: 12345678, isID: true, valid: true},
		{id: 123456789, isID: true, valid: true}, // digits in a string are an ID, as GitLab reads :id
		{id: 99999999999, isID: true, valid: true},
		{valid: false},
	}
	for i, c := range cases {
		id, isID := refs[i].ID()
		if isID != c.isID || id != c.id || (c.path != "" && refs[i].String() != c.path) {
			t.Errorf("[%d] %q: id=%d,%v", i, refs[i].String(), id, isID)
		}
		if (refs[i].Validate() == nil) != c.valid {
			t.Errorf("[%d] %q: Validate() = %v, want valid=%v", i, refs[i].String(), refs[i].Validate(), c.valid)
		}
	}
	out, err := json.Marshal(refs[:4])
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != `["team-a/app",12345678,"123456789",99999999999]` {
		t.Errorf("round trip changed what was written: %s", out)
	}
}

func TestGitlabRunTokensValidate(t *testing.T) {
	ok := &GitlabRunTokens{
		RenovatedProject: &GitlabRenovatedProject{AdditionalPermissions: []string{"merge_merge_request"}},
		Read:             &GitlabReadTargets{Groups: []GitlabRef{NewGitlabRefPath("team-a")}},
	}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	// Fails if a permission that lets a run give itself more access gets
	// through: one for each entry of forbiddenPermissionParts, and only that
	// entry matches it.
	for _, perm := range []string{
		"create_impersonation_token", "create_deploy_key", "create_ssh_certificate", "create_oauth_application",
		"read_secret", "read_variable", "read_secure_file", "create_trigger", "create_runner",
		"create_member", "create_invitation", "approve_access_request", "create_saml_group_link",
		"create_ldap_admin_role_link", "create_service_account", "delete_saml_identity",
		"share_project", "create_user", "delete_organization_user", "create_email", "revoke_support_pin",
	} {
		bad := &GitlabRunTokens{RenovatedProject: &GitlabRenovatedProject{AdditionalPermissions: []string{perm}}}
		want := "renovatedProject.additionalPermissions: " + perm + " manages credentials, secrets or membership and is never given to a run's token"
		if err := bad.Validate(); err == nil || err.Error() != want {
			t.Errorf("Validate() = %v, want %q", err, want)
		}
	}
	// Fails if a malformed path reaches GitLab instead of being refused here.
	badRef := &GitlabRunTokens{Read: &GitlabReadTargets{Projects: []GitlabRef{NewGitlabRefPath("/team-a/")}}}
	const want = `"/team-a/" is not a GitLab ID or full path`
	if err := badRef.Validate(); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("Validate() = %v, want an error containing %q", err, want)
	}
}

// Fails if a RenovateJob without run tokens is written with an empty runTokens,
// which its CRD refuses.
func TestUnsetRunTokensAreOmitted(t *testing.T) {
	spec, err := json.Marshal(RenovateJobSpec{})
	if err != nil {
		t.Fatal(err)
	}
	status, err := json.Marshal(RenovateJobStatus{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(spec)+string(status), "runTokens") {
		t.Errorf("got spec %s and status %s, want neither to name runTokens", spec, status)
	}
}

// Fails if a template's runTokens.github does not reach a RenovateJob that sets
// none, if the job's own does not win, or if a copy shares the list of
// repositories with its original.
func TestGithubRunTokensAreMergedAndCopied(t *testing.T) {
	template := RenovateJobSpec{RunTokens: RunTokens{Github: &GithubRunTokens{Read: &GithubReadTargets{Repositories: []string{"me/presets"}}}}}
	if got := MergeTemplateSpec(template, RenovateJobSpec{}); !reflect.DeepEqual(got.RunTokens, template.RunTokens) {
		t.Errorf("a job without runTokens gets %+v, want the template's", got.RunTokens)
	}
	own := RenovateJobSpec{RunTokens: RunTokens{Github: &GithubRunTokens{Read: &GithubReadTargets{}}}}
	if got := MergeTemplateSpec(template, own); !reflect.DeepEqual(got.RunTokens, own.RunTokens) {
		t.Errorf("a job with its own runTokens gets %+v, want its own", got.RunTokens)
	}

	c := template.DeepCopy()
	if !reflect.DeepEqual(c.RunTokens, template.RunTokens) {
		t.Errorf("the copy has %+v, want the original's", c.RunTokens)
	}
	c.RunTokens.Github.Read.Repositories[0] = "me/changed"
	if got := template.RunTokens.Github.Read.Repositories[0]; got != "me/presets" {
		t.Errorf("changing the copy changed the original to %q", got)
	}
}
