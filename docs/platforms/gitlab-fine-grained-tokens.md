# GitLab — Fine-grained Tokens

Normally every Renovate run gets the same long-lived GitLab token, one that can push to every
project the bot can reach. With `runTokens.gitlab`, the operator instead creates a new
token for each **run**, the Kubernetes Job that renovates one project. That token can only change
the project the run renovates, and the operator deletes it when the run ends. A run that executes
something malicious, such as a compromised dependency's install script, can no longer change your
other projects.

Every token belongs to the same bot account, so Renovate still recognises its own merge requests
and dependency dashboard from one run to the next.

This uses GitLab's
[fine-grained personal access tokens](https://docs.gitlab.com/auth/tokens/fine_grained_access_tokens/),
which need GitLab 19.5 or later.

Looking for the simple setup with one token? [GitLab using PAT](./gitlab.md)

---

## 1. Create the bot

Use a [group service account](https://docs.gitlab.com/user/profile/service_accounts/) as the bot,
so no person owns it. As a group Owner,
[create it](https://docs.gitlab.com/api/service_accounts/#create-a-group-service-account) and
[add it as a Developer](https://docs.gitlab.com/api/group_members/#add-a-group-member) to every
group Renovate should work on:

```sh
glab api --method POST groups/<group-id>/service_accounts \
  -f name="Renovate Bot" -f username=renovate-bot

glab api --method POST groups/<group-id>/members \
  -f user_id=<service-account-user-id> -f access_level=30   # 30 = Developer
```

The bot's [role](https://docs.gitlab.com/user/permissions/#roles) is the outer limit: GitLab checks
[both the token and the bot's own access](https://docs.gitlab.com/auth/tokens/fine_grained_access_tokens/#how-fine-grained-tokens-authorize-each-request)
on every request. Developer is enough for branches, merge requests and the dependency dashboard.

Keep the bot a Developer. Once a token has `push_code`, a `git push` is checked against the bot's
role and the branch's protection, not against the token's other permissions. Under GitLab's default
protection, a run of a Maintainer bot could push straight to its project's default branch, or open
a merge request with [push options](https://docs.gitlab.com/topics/git/commit/#push-options-for-merge-requests)
that GitLab merges automatically, even without `merge_merge_request`. A Developer bot's run can do
neither. To let Renovate merge, see [Let Renovate merge](#let-renovate-merge).

> **Note:** GitLab emails a token's owner when a token is created and when it is revoked. A service
> account created as above has a no-reply address, so these emails go nowhere. A regular user as the
> bot, or a service account with a real address, gets two emails for every run.

## 2. Create the bot's minting token

As a group Owner,
[create a token for the service account](https://docs.gitlab.com/user/profile/service_accounts/#create-a-personal-access-token-for-a-service-account)
with the `api` scope: **Service accounts** > ⋮ > **Manage access tokens** > **Generate token**.

This is the **minting token**. It never reaches a run: the operator keeps it for its own GitLab
calls, mainly creating and deleting the runs' tokens. An `api` token can grant everything the runs
get. To give the operator a narrower one, see
[Narrowing the minting token](#narrowing-the-minting-token).

When the minting token expires, no more runs start. The RenovateJob shows its expiry date, so
[replace it](#changing-the-minting-token) before then.

### Already running Renovate on GitLab?

Keep your bot: Renovate only recognises the merge requests and dependency dashboard of the user it
runs as, so a new bot would open them all again.

If the `RENOVATE_TOKEN` in your `secretRef` Secret is an `api` token of that bot, it is already a
valid minting token. Put it in the Secret from step 3, and remove `RENOVATE_TOKEN` from the
`secretRef` Secret.

## 3. Create the Secret

```yaml
kind: Secret
apiVersion: v1
type: Opaque
metadata:
  name: renovate-gitlab-minter
  namespace: renovate
  labels:
    renovate-operator.mogenius.com/allow-ref: "true"
stringData:
  token: <minting token>
```

> **Note:** the `allow-ref` label opts the Secret in to being read at a key you choose. It is
> enforced once the [policy engine](../security/security.md) is enabled. Set it now so enabling the
> policy later does not break this job.

## 4. Create the RenovateJob

```yaml
apiVersion: renovate-operator.mogenius.com/v1alpha1
kind: RenovateJob
metadata:
  name: renovate-team-a
  namespace: renovate
spec:
  schedule: "0 * * * *"
  image: renovate/renovate:45.43.0
  parallelism: 2
  provider:
    name: gitlab
  discoverTopics: [renovate]
  runTokens:
    gitlab:
      secretName: renovate-gitlab-minter
      tokenSecretKey: token
```

> **Note:** `secretRef` is not needed: each run gets its own `RENOVATE_TOKEN`. You can still use
> `secretRef` for other environment variables, but keep GitLab tokens out of it: the run's token
> replaces `RENOVATE_TOKEN`, but a token under any other name would still reach the runs. The
> operator refuses a RenovateJob that sets `RENOVATE_TOKEN` in `extraEnv` or mounts the minting
> token into its pods.

## How it works

About once a minute, the operator
[asks GitLab about the minting token](https://docs.gitlab.com/api/personal_access_tokens/#self-inform)
and checks that it is still valid and can grant everything the runs will ask for. An `api` token
can; a fine-grained token must hold each permission. If not, the RenovateJob shows
`CredentialsReady=False` with the reason, and no run starts.

Then, for each run:

1. Just before the run starts, the operator creates a token in GitLab, valid for at most two days,
   that can change only **the project the run renovates**, and read the bot's other projects, for
   example to fetch shared presets. The table below lists its permissions.
2. It writes the token as `RENOVATE_TOKEN` into a Secret for that run only.
3. When the run ends, it revokes the token in GitLab and deletes the Secret.

The discovery run gets a token that can only list and read the bot's projects.

If a run is cancelled or its Job is deleted, the operator revokes its token within a few minutes.
Deleting a RenovateJob waits until its tokens are revoked, and retries while GitLab cannot be
reached. Tokens the operator cannot revoke expire on their own within two days: when the operator
is not running, when the minting token's Secret is gone or GitLab rejects the token, or when you
remove `runTokens.gitlab` while runs are going.

### What a run's token can do

| Where | Permissions |
|---|---|
| The project the run renovates | The read permissions below, plus `push_code`, `create_commit_status`, `read_merge_request`, `create_merge_request`, `update_merge_request`, `read_work_item`, `create_work_item`, `update_work_item`, `delete_work_item` |
| Where runs may read ([`read`](#limit-what-runs-can-read)) | `read_project`, `read_repository`, `download_code`, `read_branch`, `read_commit`, `read_repository_tag`, `read_release`, `read_package` |
| The bot's own account | `read_user` |
| GitLab itself | `read_metadata`, `read_user` |

The discovery run's token has the same read permissions, plus `read_project` and `read_user` on
the bot's account, to list its projects, and `read_metadata`.

Permission names are the API form of the names in GitLab's lists for the
[REST API](https://docs.gitlab.com/auth/tokens/fine_grained_access_tokens_rest/) and for
[Git and other operations](https://docs.gitlab.com/auth/tokens/fine_grained_access_tokens_other/):
the action, then the resource, in lower case with underscores. **Merge** under **Merge Request** is
`merge_merge_request`; **Push** under **Code** is `push_code`.

## Fields

| Field | Description |
|---|---|
| `secretName`, `tokenSecretKey` | Secret and key holding the minting token. |
| `renovatedProject.additionalPermissions` | Extra permissions on the project the run renovates, such as `merge_merge_request`. |
| `read.groups`, `read.projects` | Where runs may read, by full path or numeric ID. Defaults to everywhere the minting token reaches. |

The operator refuses permissions that manage credentials, secrets or membership, such as
`create_personal_access_token`, `read_variable` or `create_member`, so a run can never give itself
more access. With a [narrow minting token](#narrowing-the-minting-token), everything you add must
also be in it; otherwise the RenovateJob shows the missing permissions and no run starts.

### Let Renovate merge

To automerge, the bot must be allowed to merge into the target branch, and runs need the
permission for Renovate's merge call. GitLab's default lets only Maintainers merge into the default
branch. Rather than making the bot a Maintainer, allow it in the branch's
[protection rule](https://docs.gitlab.com/user/project/repository/branches/protected/#push-and-merge-permissions):

- **Premium and Ultimate:** add the bot under **Allowed to merge**.
- **Free:** set **Allowed to merge** to **Developers + Maintainers**. Every Developer can then merge.

Then add the permission:

```yaml
  runTokens:
    gitlab:
      secretName: renovate-gitlab-minter
      tokenSecretKey: token
      renovatedProject:
        additionalPermissions: [merge_merge_request]
```

A Maintainer bot also works, but every run can then change its project's default branch, as
described in [Create the bot](#1-create-the-bot).

### Limit what runs can read

By default, runs can read every project the minting token reaches. To narrow it, list the groups
and projects. A group includes everything below it.

```yaml
      read:
        groups: [team-a]                          # a full path
        projects: [platform/renovate-presets, 12345678]   # a path and an ID
```

Each entry is a numeric ID or a full path. Digits are an ID, with or without quotes; anything else
is a path. An ID keeps working when the group or project is renamed or moved; a path is easier to
read.

Remember the project holding your shared presets, or runs cannot fetch them. An empty `read: {}`
lets runs read only the project they renovate.

### Private packages and images on GitLab

Renovate uses the run's token for GitLab's API, but not for package managers: looking up npm, Maven
or other packages in a GitLab registry, or images in GitLab's container registry, needs Renovate's
[`hostRules`](https://docs.renovatebot.com/configuration-options/#hostrules). Create a read-only
token for them, because Renovate hands it on to tools such as npm. It needs the permissions listed
under "Where runs may read" [above](#what-a-runs-token-can-do), and `read_container_repository` for
images.

```yaml
kind: Secret
apiVersion: v1
type: Opaque
metadata:
  name: renovate-registries
  namespace: renovate
stringData:
  hostRules: |
    [
      {"matchHost": "https://gitlab.com/api/v4/", "token": "<read-only token>"},
      {"matchHost": "registry.gitlab.com", "hostType": "docker", "username": "renovate", "password": "<read-only token>"}
    ]
```

```yaml
  extraEnv:
    - name: RENOVATE_HOST_RULES
      valueFrom:
        secretKeyRef:
          name: renovate-registries
          key: hostRules
```

## Sharing one setup across teams

Put the field in a [shared template](../configuration/shared-templates.md). The Secret name is
looked up in each RenovateJob's own namespace, so every team keeps its own bot and minting token:

```yaml
apiVersion: renovate-operator.mogenius.com/v1alpha1
kind: ClusterRenovateJobTemplate
metadata:
  name: gitlab-default
spec:
  provider:
    name: gitlab
  runTokens:
    gitlab:
      secretName: renovate-gitlab-minter
      tokenSecretKey: token
```

Give each team its own bot, a member of only that team's groups. The runs' tokens can never reach
further than the bot, so this keeps teams apart.

## Changing the minting token

To replace the minting token, for example before it expires, put the new token in the Secret.
Within a minute, the operator:

- checks the new token before it creates any more run tokens;
- looks up the IDs of your groups and projects again;
- leaves runs that are already going alone. Their tokens keep working, and are revoked when the
  runs end, as usual.

If you rotate or revoke the old token in GitLab before updating the Secret, no new run starts
until the Secret holds the new token. The RenovateJob shows `CredentialsReady=False` until then.

Keep the same bot. GitLab does not let a different bot's token delete the old bot's run tokens:
the operator marks them `abandonedAt`, and they expire on their own within two days. Renovate also
no longer recognises the old bot's merge requests and dependency dashboard, and opens new ones.

## Status

The **RenovateJob** shows whether the minting token is usable, when it expires, the numeric IDs of
the groups and projects you listed, and the discovery run's token. `kubectl get renovatejobs -o wide`
shows the first two:

```yaml
status:
  conditions:
    - type: CredentialsReady
      status: "True"
      reason: Ready
      message: the minting token "renovate-minter" (id 31000001) of GitLab user 45000001 can create every token the runs need
  runTokens:
    gitlab:
      mintingToken:
        id: 31000001
        name: renovate-minter
        userId: 45000001
        expiresAt: "2026-12-25"
      resolved:                    # what you listed, and its ID
        mintingTokenId: 31000001
        endpoint: https://gitlab.com/api/v4
        groups:
          team-a: 150000001
        projects:
          platform/renovate-presets: 90000002
      discoveryToken:
        id: 31000002
        revokedAt: "2026-12-18T18:56:24Z"
        # same fields as a project's token, below
```

GitLab's token API only accepts numeric IDs, so the operator looks each entry up once and keeps the
answer here. A path keeps the ID it had then, even if the group or project is later renamed, moved,
or deleted and created again. To look everything up again, annotate the RenovateJob. The operator
removes the annotation once done:

```sh
kubectl annotate renovatejob -n renovate renovate-team-a renovate-operator.mogenius.com/gitlab-resolve=true
```

Each **RenovateProject** shows its latest run's token: its ID in GitLab, which matches GitLab's
audit events, and what it could do:

```yaml
status:
  executorToken:
    id: 31000003                 # the token's ID, never the token
    mintedAt: "2026-12-18T18:56:41Z"
    expiresAt: "2026-12-20"
    revokedAt: "2026-12-18T18:57:20Z"
    scopes:
      - access: selected_memberships
        projectIds: [90000003]
        permissions: [create_commit_status, create_merge_request, push_code, ...]
      - access: all_memberships
        permissions: [download_code, read_branch, read_commit, ...]
      - access: user
        permissions: [read_user]
      - access: instance
        permissions: [read_metadata, read_user]
```

In GitLab, the runs' tokens are listed on the bot's access tokens page, named
`renovate:<namespace>/<RenovateJob>:<project>` (or `:discovery`). To see a project's scopes without
changing anything, trigger a [dry run](../operations/custom-branch-runs.md) of it.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `CredentialsReady=False`, `MintingTokenInvalid` | GitLab rejects the minting token, the Secret or key is missing, or the Secret lacks the `allow-ref` label. The token may have expired or been revoked: [replace it](#changing-the-minting-token). |
| `CredentialsReady=False`, `MintingTokenInsufficient` | The minting token cannot grant what runs ask for. The message lists the missing permissions: add them to the minting token, or remove them from the RenovateJob. |
| `CredentialsReady=False`, `TargetNotFound` | A path or ID in `read` does not exist, or the bot cannot see it. |
| `CredentialsReady=False`, `GitlabRequestFailed` | The operator could not reach GitLab, or GitLab answered with an error. The message names the request; the operator's log has the whole error. It tries again every minute. |
| A run fails before it starts, and its RenovateProject shows `status.executorToken.error` | The operator could not create the run's token; the error says why. The project runs again at its next schedule. |
| A RenovateJob or RenovateProject stays in `Terminating` | The operator revokes its tokens first, and retries while GitLab cannot be reached or answers with an error; its log says why. It stops waiting a day after the tokens' expiry date. |
| `Accepted=False`, `InvalidSpec` | A `RENOVATE_TOKEN` or the minting token would reach the pods, a refused permission is listed, or webhook sync has no `webhook.sync.secretRef`. Follow the message. |
| Renovate logs a 403 with `insufficient_granular_scope` and a name like `[Merge Request: Merge]` | The run's token lacks that permission. Add it (`merge_merge_request`) to `renovatedProject.additionalPermissions`, and to the minting token if it is a narrow one. |
| Renovate logs a plain 403 | The bot's role is too low, for example for a protected branch. No token setting fixes this. |

GitLab describes its errors under
[Requests without the required permission](https://docs.gitlab.com/auth/tokens/fine_grained_access_tokens/#requests-without-the-required-permission).

## Narrowing the minting token

An `api` token can do anything the bot's role allows, such as starting pipelines. To keep the
minting token as small as the runs need, use a fine-grained token with only their permissions plus
the right to manage the bot's tokens. GitLab never lets a token create a token stronger than
itself, so the minting token must hold every permission the runs get.

A service account cannot get a fine-grained token from GitLab's UI or its
[token API](https://docs.gitlab.com/api/service_accounts/#create-a-personal-access-token-for-a-group-service-account),
which only create legacy tokens. Instead, the bot creates one for itself with its `api` token,
which you then delete:

```sh
# 1. Create the narrow token, using the api token
curl --request POST "https://gitlab.com/api/v4/user/personal_access_tokens" \
  --header "PRIVATE-TOKEN: <api token>" --header 'Content-Type: application/json' \
  --data @- <<'JSON'
{
  "name": "renovate-minter",
  "expires_at": "<YYYY-MM-DD>",
  "granular_scopes": [
    {"access": "all_memberships", "permissions": [
      "read_group", "read_project", "read_repository", "download_code", "read_branch", "read_commit",
      "read_repository_tag", "read_release", "read_package", "push_code", "create_commit_status",
      "read_merge_request", "create_merge_request", "update_merge_request", "read_work_item",
      "create_work_item", "update_work_item", "delete_work_item"]},
    {"access": "user", "permissions": [
      "create_personal_access_token", "read_personal_access_token",
      "revoke_personal_access_token", "read_user", "read_project"]},
    {"access": "instance", "permissions": ["read_metadata", "read_user"]}
  ]
}
JSON

# 2. Delete the api token
curl --request DELETE "https://gitlab.com/api/v4/personal_access_tokens/self" \
  --header "PRIVATE-TOKEN: <api token>"
```

Then put the narrow token in the Secret from step 3. Add anything you put in
`renovatedProject.additionalPermissions`. `read_group` lets the operator look up the groups you
list. To cover only some groups, use
`"access": "selected_memberships"` with their `"group_ids"` instead of `all_memberships`.

To renew the narrow token, run the same request with the narrow token itself in place of the `api`
token, put the new token in the Secret, and once the RenovateJob shows the new token's ID under
`status.runTokens.gitlab.mintingToken`, delete the old one:

```sh
curl --request DELETE "https://gitlab.com/api/v4/personal_access_tokens/<old token id>" \
  --header "PRIVATE-TOKEN: <new token>"
```

If the bot is a regular user, it can also create the token in **User settings** > **Access
tokens**.

## Limitations

- **GitLab only.** Other platforms keep using `secretRef` or `githubAppReference`.
- **Reads are broad by default.** Set `read` to narrow them.
- **Webhook sync needs its own token** in `webhook.sync.secretRef`, because managing webhooks needs
  the Maintainer role. The operator refuses webhook sync without it.
- **All runs share the bot's rate limit**, and each run adds about seven requests to Renovate's own.
  GitLab.com allows a Free user
  [100 requests a minute](https://docs.gitlab.com/user/gitlab_com/rate_limits/), so keep
  `parallelism` low there. When the limit is reached, runs wait a minute and then start. A
  scheduled discovery that reaches it waits for its next schedule.
- **Package registries need their own token**, also GitLab's. See
  [Private packages and images on GitLab](#private-packages-and-images-on-gitlab).
- **A shared Renovate cache is not separated.** With `config.forwardCacheToJobs` or a cache volume
  shared between runs, a compromised run can write cache entries that other projects' runs trust.
