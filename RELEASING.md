# Releasing

`CloudAMQP.AmqpClient` and `CloudAMQP.AmqpClient.Hosting` are released together, with the same version. The version comes from the Git tag and follows [SemVer](https://semver.org). A version with a `-` suffix, like `0.1.0-preview.1`, is a prerelease.

## Checklist

1. In `CHANGELOG.md`, rename `## [Unreleased]` to the version and date, like `## [0.1.0-preview.1] - 2026-12-20`, and add an empty `## [Unreleased]` above it. In both projects under `src`, move the lines of `PublicAPI.Unshipped.txt` to `PublicAPI.Shipped.txt` (keep the `#nullable enable` line in both), so that the next release shows only what changed since this one. Merge this to `main`.
2. Tag that commit on `main` and push the tag. Nothing checks that the commit is on `main`: the release workflow runs for a `v*` tag on any commit, and the `nuget` environment checks only the tag name. So it is your job to tag the right commit:

   ```sh
   git tag v0.1.0-preview.1
   git push origin v0.1.0-preview.1
   ```

3. Follow the run of `.github/workflows/release.yml`. It:
   - fails if the tag is not `v` and a SemVer version without build metadata (nuget.org drops a `+build` suffix), or if `CHANGELOG.md` has no section for the version,
   - runs `.github/workflows/ci.yml` on the tagged commit,
   - packs both packages and their symbol packages (`.snupkg`) and keeps them as the `packages` artifact of the run,
   - when CI passes, pushes the packages to nuget.org with trusted publishing, from the `nuget` environment,
   - creates a GitHub release for the tag, with the changelog section as notes and the packages attached.

   A failed run can be run again: the push skips packages that nuget.org already has.

nuget.org does not let anyone delete or replace a version, only unlist it. To fix a bad release, release a new version.

## One-time setup

- nuget.org: an organization account that owns the packages, with the maintainers as members.
- nuget.org: reserve the package ID prefix `CloudAMQP.` for that account (send the request to account@nuget.org), so that only it can push packages whose IDs start with it.
- GitHub: an environment named `nuget` that only `v*` tags can deploy to (deployment branches and tags), with required reviewers if a second person must approve each release. Without it, anyone who can push a tag can publish.
- nuget.org: a trusted publishing policy, owned by that account, for the repository `cloudamqp/amqp-client.net`, the workflow file `release.yml` and the environment `nuget`, so that only that job gets a token.
- GitHub: the repository secret `NUGET_USER`, the nuget.org user name (not the email) that the policy belongs to.

## After the first release

- At 1.0, remove `--prerelease` from the install commands and the preview note at the top of `README.md`.
- TODO: set `PackageValidationBaselineVersion` in `src/Directory.Build.props` to the released version, so that `dotnet pack` fails on a breaking change to the API of the last release. Move it forward when a release breaks the API on purpose.
