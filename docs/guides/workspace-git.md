# Workspace Git

Use a Drive9 workspace as a private HTTPS Git remote. This requires a region with Workspace Git enabled, Git 2.30 or newer, and a Drive9 context authorized for the repository. No mount is needed on the client. For fast working copies on mounts, keep using `drive9 git clone --fast`.

## Set up one workspace

Unset `DRIVE9_VAULT_TOKEN` and `DRIVE9_API_KEY` to use context credentials. An exported vault token takes precedence and is unsupported for Git setup. An exported API key overrides the selected context credential.

Select your workspace with `drive9 ctx use <context>`, then run this once per environment.

```sh
drive9 git setup --json
```

Omit `--space` for the default space. To select another space on the same workspace, run `drive9 git setup --space team-a --json` with its alias or ID. If you have permission to create a space, setup can create an unknown alias during discovery. Check the spelling before running setup. Run setup once per space. Each gets a separate credential configuration and existing remotes stay unchanged. Use the returned prefix even when you selected an alias. Hosted Git requires the main filesystem view.

On success, stdout contains only `space` and `remote_prefix`. The prefix ends in `/`. On failure, stop on the nonzero exit status and read stderr. Do not guess a region or construct a workspace ID from an API key.

The following examples use `$prefix` for the returned `remote_prefix`. Replace `shop` with a repository name of 1–63 lowercase ASCII letters, digits, dots, underscores or hyphens. Start with a letter or digit. Avoid consecutive dots and trailing dots. Repository names cannot end in `.git` or `.wiki`. Workspace Git v1 does not support wikis. Reuse the prefix for as many repositories as needed.

## Push a branch

Start with a commit on a named branch. Check `git remote -v` first. If `origin` is unused and you want to set upstream tracking, run the following commands.

```sh
git remote add origin "${prefix}shop.git"
git push -u origin HEAD
git push origin HEAD
```

To preserve an existing remote or upstream, choose an unused name such as `drive9` and omit `-u`.

```sh
git remote add drive9 "${prefix}shop.git"
git push drive9 HEAD
```

For a platform-provisioned working tree, check the destination with `git remote -v` and name it explicitly when pushing. Creating a new repository requires creation permission. The first push should contain a single branch. A probe or dry run cannot provision a repository.

## Hand off to another agent

Record the remote URL, branch and full SHA. Keep a branch or tag pointing to the commit for long-lived handoffs. Give the next agent independent authorization, then run setup again in the new environment. Verify the remote prefix matches before cloning.

```sh
git clone "${prefix}shop.git" handoff
git -C handoff checkout --detach "$sha"
test "$(git -C handoff rev-parse HEAD)" = "$sha"
```

After a disconnect, set `remote` to the destination you pushed to (for example, `remote=drive9`) and `branch` to the destination branch. Compare `git ls-remote "$remote" "refs/heads/$branch"` with `git rev-parse HEAD` before retrying. Never force-push to recover an ambiguous result. If Apple Git 2.39.3 disconnects on a large push, retry with a newer Git client. On a 2 MiB test push, `git -c http.postBuffer=4194304 push "$remote" "HEAD:refs/heads/$branch"` also worked. This is a per-command workaround, not a repository size limit.

## Credentials and troubleshooting

Setup adds a workspace-specific include to the user's global Git config. It sets the username to `drive9` for that prefix, enables HTTP path matching and resets earlier credential helpers for that prefix. The helper calls `POST /v1/git/access` on the current Drive9 HTTPS origin for each lookup. Git receives the username `drive9` and a temporary repository ticket. The helper ignores store and erase. Never paste credentials into remotes, task descriptions or logs.

Use a trusted Git configuration. The helper refuses to request a ticket when it detects a later conflicting helper. Check repository-local and command-line credential settings if that happens. A later empty helper can remove the installed helper, and `credential.useHttpPath=false` prevents Git from passing the repository path. Run setup in the affected checkout to check for workspace-wide overrides. Keep credential tracing off. Rerun setup if the executable moves. Without environment overrides, switching contexts changes which credential is presented at the next lookup. Refresh expired authorization for 401. For 403, check the active workspace and repository grant. If storage is unavailable, retain the remote and contact the operator before retrying.
