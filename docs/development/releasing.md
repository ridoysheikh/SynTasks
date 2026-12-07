# Releasing

Releases are built **on a maintainer's machine** and published as files of a GitHub release. GitHub doesn't build anything; it only hosts the files.

## What a release contains

| File | For |
| --- | --- |
| `syntasks-<v>-py3-none-any.whl` | `pip install` |
| `syntasks-<v>.tar.gz` | the source distribution |
| `syntasks.tar.gz` | the same source distribution under a fixed name, for the "latest" link |
| `SHA256SUMS` | checksums of all of them |

## Cut a release

1. Make sure `main` is clean and green (lint and tests; see [Testing](testing.md)).
2. Add a `## [X.Y.Z]` section to `CHANGELOG.md` and commit it.
3. Run the script:

   ```bash
   scripts/release.sh 0.2.0 --dry-run    # optional: checks, tests and build only; look at dist/
   scripts/release.sh 0.2.0
   ```

The script checks the tree, the branch, the tag and the changelog. It then runs ruff, mypy and pytest, builds `dist/` with `uv build`, validates it with `twine check`, and installs the wheel alone into an empty environment to check that it pulls in no other package, imports as the right version and runs `syntasks`. Finally it tags `v0.2.0`, pushes `main` and the tag, and creates the GitHub release, with the changelog section plus install instructions as notes.

The script sets `__version__` and the install links in `README.md` and `docs/getting-started/install.md` itself, and commits them as `release: vX.Y.Z` before tagging. A dry run puts them back.

## Latest

The highest stable version is marked **Latest** on GitHub, and the `latest` git tag moves to it, so `releases/latest/download/syntasks.tar.gz` always installs the newest. Prereleases and patches to older versions change neither. A draft doesn't move the tag; the script prints the command to run once you publish it.

- A version with a suffix, such as `0.3.0-rc.1`, becomes a **prerelease**.
- `--draft` publishes a draft to check before announcing; `--skip-tests` skips lint, types and tests (the wheel smoke test still runs).

You need `uv`, and `gh` signed in with permission to create releases.

## Versions

SynTasks follows [semantic versioning](https://semver.org). Until 1.0, minor versions may break things, and the changelog says how to upgrade.
