---
name: release
description: Plan or publish Docket's joint Python and Rust release, including its tag, release notes, registry checks and recovery. Never release unless the developer asks. Only a human chooses the tagline.
---

# Releasing Docket

One GitHub release tagged `vX.Y.Z` publishes pydocket to PyPI and both
docket-rs-macros and docket-rs to crates.io. Release all three even if only
one language changed. Only an admin can create a tag. Confirm the tag,
target commit and title with the developer before creating the release.
Neither registry accepts a published version a second time.

## Pick a version

The developer picks the version. While Docket is at 0.x, use a patch bump
for fixes and a minor bump for features or breaking changes.

There is no version bump commit. The Python build reads the tag through
hatch-vcs. The Rust workspace stays at `0.0.0-dev`, including builds from
Git tags. The Rust publish job writes the release version into its checkout,
including the exact macro dependency and the three local lockfile entries.
It verifies both crates together before publishing.

## Prepare the release

Wait for every push workflow on the target commit on main to finish green.

```bash
gh run list --commit <full sha> --event push --json name,status,conclusion
```

The chaos job installs the newest tagged pydocket from PyPI. If the tag
exists before the package does, the job can fail. Once the package is on
PyPI, use `gh run rerun <run id> --failed` to run the failed jobs again.

From a checkout of the target commit, compare the Python requirements with
the [Conda recipe](https://github.com/conda-forge/pydocket-feedstock).

```bash
uv run --locked python release/check_conda.py
```

The check uses the locked packages to expand extras and checks the oldest
Python build on each platform. If it prints a diff, prepare the recipe
changes before tagging. Coordinate them with the version PR if they only
apply to the new release.

Summarize the changes since the previous release. Tell the developer about
first-time contributors so they can thank them. Ask for their tagline and
the line or two they want above GitHub's generated notes. If they ask, help
them brainstorm a tagline, but never choose one yourself or write one they
didn't ask for. Never write or suggest the opening line. Use the words
they choose exactly. Wait for them before creating the release.

## Publish

Use the previous joint tag as the start of the notes. For the first joint
release use `python/v0.34.0`, which points to the same commit as
`rust/v0.34.0`. Leave historical tags in place.

```bash
gh release create vX.Y.Z --target <full sha> \
  --title "vX.Y.Z - <their tagline>" \
  --notes "<their line>" --generate-notes --notes-start-tag <previous tag>
```

The two trusted publishing workflows keep their own registry environments
and run their language's checks. Use background agents as described in
the `monitor-pr` skill to watch both through completion. Verify all three
versions on the registries.

```bash
curl -fsS https://pypi.org/pypi/pydocket/X.Y.Z/json | jq -r .info.version
curl -fsS https://crates.io/api/v1/crates/docket-rs-macros/X.Y.Z | jq -r .version.num
curl -fsS https://crates.io/api/v1/crates/docket-rs/X.Y.Z | jq -r .version.num
```

Once the source archive appears on PyPI, conda-forge opens a version PR
and merges it when CI passes. Check the feedstock for a failed build or
missing dependency if the version hasn't appeared on the channel.

```bash
gh pr list -R conda-forge/pydocket-feedstock
curl -fsS https://api.anaconda.org/release/conda-forge/pydocket/X.Y.Z | jq -r '.distributions[].basename'
```

## Recover a failed publish

Check all three registries before retrying. If a workflow failed before
publishing anything and the failure was transient, rerun its failed jobs.
Keep the tag and any published packages in place. A rerun uses the
workflow from the tagged commit.

If only the macros reached crates.io, tell the developer. To finish that
version manually with their approval, start in a clean checkout of the
tag, enter `rust/`, run `python3 ../release/version.py rust vX.Y.Z`, and
publish only the missing crate with
`cargo publish --locked --allow-dirty -p docket-rs`. If a fix needs a
different commit after any package was published, agree on a new joint
version with the developer.
