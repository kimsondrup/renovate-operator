# GitHub App — A Token per Run

With a [GitHub App](./github-app-native.md), every Renovate run normally gets a token that can change
every repository the App is installed on. With `runTokens.github`, the operator instead creates
tokens for each **run**, the Kubernetes Job that renovates one repository:

- one with the App's permissions, for **that repository only**
- one that can only **read**, for shared presets and your other private repositories

A run that executes something malicious, such as a compromised dependency's install script, can no
longer change your other repositories. The operator revokes both tokens when the run ends.

---

## Set it up

You need a RenovateJob that already works with
[`githubAppReference`](./github-app-native.md). Add `runTokens.github`:

```yaml
spec:
  provider:
    name: github
  githubAppReference:
    secretName: github-app-credentials
    appIdSecretKey: APP_ID
    installationIdSecretKey: INSTALL_ID
    pemSecretKey: PEM
  runTokens:
    github: {}
```

The App needs no new permissions, and pull requests keep the same author.

## Choose what runs may read

By default, runs can read every repository the App is installed on. To narrow that, list the ones
they need:

```yaml
runTokens:
  github:
    read:
      repositories: [my-org/renovate-presets]
```

With `read: {}`, a run can read only the repository it renovates and public ones.

The owner must be the account the App is installed on. The discovery run always sees the names of
all the App's repositories.

## What stays the same

Webhook sync, fork filtering and discovery keep working without changes. The operator still uses the
App for those itself.

## Limitations

- **Needs a GitHub App.** GitHub has no way to create personal access tokens for the operator.
- **Git clones of other private repositories fail**, for example private submodules or Go modules
  fetched with git. Reading their files, tags and releases works.
- **Tokens expire after an hour**, which is GitHub's limit. If a run is cancelled or its Job is
  deleted, its tokens stay valid until then.
- **Not together with `hostRules` of a
  [GitHubAppInstallationSet](./github-app-installation-set.md).**
- **`extraEnv` cannot set `RENOVATE_TOKEN` or `RENOVATE_ADDITIONAL_CONFIG_FILE`**, which the operator
  sets itself.
