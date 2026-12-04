# Releasing

Every release is a GitHub release, and the release workflows create its tag. Don't push a version
tag by hand, and don't publish a draft release from the GitHub UI.

## Where the version comes from

The version is the `Version` constant in [`version/version.go`](version/version.go). The tag is
`v` followed by it, so `Version = "0.2.0"` releases as `v0.2.0`. Go uses that tag as the module
version: `go get` with `@v0.2.0` gets exactly that commit.

`Version` must be a semantic version Go accepts: `MAJOR.MINOR.PATCH`, optionally with a
pre-release such as `1.0.0-rc.1`, and no build metadata (`+...`). A version with a pre-release is
published as a GitHub pre-release. Check it locally with:

```bash
make version   # prints the version, or says what is wrong with it
```

CI runs the same check on every pull request.

## Releasing a version

You need write access to the repo.

1. **Bump `Version`** in `version/version.go` in a pull request, and merge it to `main`. Pick the
   number by what changed since the last release: a breaking change to the contract or to a
   setting raises MAJOR (MINOR while MAJOR is 0), a new feature MINOR, a fix PATCH.

2. **Run "Prepare release".** In the repo's **Actions** tab, choose **Prepare release**, then
   **Run workflow**. Leave **Use workflow from** on `main`. The `ref` input is the branch or commit
   SHA to release; it defaults to `main`, and must be a commit on `main`.

   The workflow reads `Version` at that commit and creates a **draft** release `v<Version>` with
   release notes generated from the pull requests merged since the last release. A draft is not
   public and creates no tag. The workflow fails, and creates nothing, if:
   - the commit is not on `main`
   - `Version` is not a valid version
   - the tag `v<Version>` already exists, or a release or draft for it does (bump `Version`)

3. **Review the draft.** On the repo's **Releases** page, open the draft and edit its notes if
   needed: call out breaking changes and anything callers or operators must do. Save it as a
   draft. Don't click **Publish release**.

4. **Run "Publish release"** the same way, with the same `ref`. It:
   1. resolves `ref` to one commit, and fails if it is not on `main`
   2. runs the full CI checks (the `CI` workflow) on that commit
   3. if they pass, publishes the draft with that commit as its target, which creates the tag

   If CI fails, nothing is published. Fix the problem in a pull request and run **Publish
   release** again; the draft is still there.

5. **Check the release.** The **Releases** page shows `v<Version>` as the latest release (or as a
   pre-release), and the **Tags** page shows the tag on the commit the workflow named in its
   summary.

### If `main` moves between steps 2 and 4

**Publish release** tags the commit `ref` points at when it runs, not the one **Prepare release**
saw. That is fine as long as `Version` is unchanged there. The draft's generated notes leave out
pull requests merged after step 2, so edit the draft if they matter, or pass the step 2 commit's
SHA as `ref` to release exactly that commit.

If `Version` changed in between, **Publish release** finds no draft for the new version and fails.
Delete the old draft, then start again at step 2.

## The release tag guard

The **Release tag guard** workflow runs when a `v*` tag is pushed or a release is published by
anyone other than the release workflows. It fails, as a warning to undo it, if:

- the release was published by hand
- the tag does not match `Version` at the tagged commit
- the tagged commit is not on `main`
- the tag has no published release

It runs after the tag exists and cannot stop it. If it fails, delete the release and the tag
(**Releases** page, then `git push --delete origin v<Version>`), and release with the steps above.
It does not run for a tag on a commit from before the workflow was added.

## Undoing a release

A published Go module version can't be taken back: the Go module proxy keeps a copy of every
version it has served. Don't delete or move a tag that has been public. To fix a bad release,
release a new version. To warn users off the bad one, add a `retract` directive for it to `go.mod`
in that new version.
