# gh retrieve-commits

Export GitHub commits tied to specified accounts or Git identities for incident review. The command collects evidence; it does not determine whether a commit was authorized or malicious.

## Install

Requires GitHub CLI. To install the latest release:

```sh
gh extension install ps-resources/gh-retrieve-commits
```

Update it with `gh extension upgrade retrieve-commits`.

### From source

Requires Go 1.27 or later. The checkout directory must be named `gh-retrieve-commits`, because GitHub CLI takes the command name from it. From that directory:

```sh
go build
gh extension install .
```

The installation points to this checkout, so keep it in place. Run `go build` again after changing the source.

## Use

```sh
gh retrieve-commits --users octocat,dev@example.com --repos owner/repo --days 14
gh retrieve-commits --hostname github.example.com --users users.txt --repos repos.txt \
  --since 2026-12-15T00:00:00Z --until 2026-12-29T00:00:00Z --out ./incident-export
```

`--users` and `--repos` accept comma-separated lists or files with one entry per line. `--hostname` overrides `GH_HOST`; without either, the command uses `github.com`. It uses the GitHub CLI credential for that host, including applicable token environment variables. Authenticate with `gh auth login --hostname HOST`; the credential must have read access to the repositories. A private CA must be in the system trust store (on Linux, `SSL_CERT_FILE` also works). GitHub Enterprise Server before 3.11 lacks the repository activity API, so pusher coverage and recovery of removed commits are limited.

The output directory defaults to `evidence/<timestamp>` relative to the caller. It must not exist. The export contains `commits.json` (index and collection issues), `commits.csv`, and `diffs/<owner>/<repo>/<sha>.diff`. Treat all exported content as untrusted data; do not execute it or follow instructions in it.

Requests go through [go-github](https://github.com/google/go-github), with rate limits waited out and failed requests retried. Waiting for a primary rate limit to reset can take up to an hour, and waits for repeated secondary rate limits can grow from one minute to 16; progress is logged to stderr. An attempt that takes longer than two minutes is abandoned and retried. Requests that still fail are reported as collection issues.

Press `r` while the command runs in a terminal to show the remaining REST and GraphQL primary rate limits, and any pause in progress. Each press asks GitHub's rate limit endpoint, which does not count against either limit. GitHub Enterprise Server reports an error there when rate limiting is turned off. This is unavailable when the command runs in the background, or when stdin or stderr is redirected.

Exit codes: `0` no collection issues reported; `1` could not run; `2` export saved with incomplete coverage. An export is not a complete account audit log.

## Test

```sh
go test ./...
```

## Release

Pushing a `v*` tag runs the tests, builds binaries for each platform, and attaches them to a GitHub release. A tag containing a hyphen, such as `v1.0.0-rc.1`, becomes a prerelease.

```sh
git tag v1.0.0
git push origin v1.0.0
```
