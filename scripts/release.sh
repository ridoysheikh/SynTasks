#!/usr/bin/env bash
# Cut a SynTasks release from this machine: check, test, build into dist/,
# tag the commit and publish the files as a GitHub release. GitHub only hosts
# the result; nothing is built there.
#
# Write the "## [X.Y.Z]" section of CHANGELOG.md and commit it first. The script
# sets the version in the code, points the install links in the docs at the new
# release and commits both. If X.Y.Z is the highest stable version it is also
# marked "Latest" and the `latest` git tag moves to it, so this always installs
# the newest: .../releases/latest/download/syntasks.tar.gz
#
#   scripts/release.sh 0.1.0                # tests, build, tag, publish
#   scripts/release.sh 0.2.0-rc.1           # a prerelease
#   scripts/release.sh 0.1.0 --dry-run      # tests and build only
#
# Options:
#   --dry-run      build dist/ but do not tag or publish
#   --skip-tests   skip ruff, mypy and pytest
#   --draft        publish as a draft release
set -euo pipefail
cd "$(dirname "$0")/.."

REPO=${SYNTASKS_REPO:-ridoysheikh/syntasks}
V=${1:-}; shift || true
V=${V#v}
DRY=0 TESTS=1 DRAFT=""
while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) DRY=1 ;;
    --skip-tests) TESTS=0 ;;
    --draft) DRAFT=--draft ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
  shift
done

die() { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }
step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

[[ "$V" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ ]] || die "usage: scripts/release.sh X.Y.Z[-pre] [options]"
TAG=v$V
# PEP 440 spelling of the version, as in the wheel name (0.2.0-rc.1 -> 0.2.0rc1)
PYV=$(echo "$V" | sed -E 's/-(a|alpha)\.?/a/; s/-(b|beta)\.?/b/; s/-rc\.?/rc/')

step "Checks"
command -v uv >/dev/null || die "uv is required"
[ -z "$(git status --porcelain)" ] || die "the working tree has changes; commit or stash them"
if [ "$DRY" = 0 ]; then
  git rev-parse -q --verify HEAD >/dev/null && git symbolic-ref -q HEAD >/dev/null || die "not on a branch"
  git fetch --quiet --tags --force origin   # --force: the `latest` tag moves
  ! git rev-parse -q --verify '@{u}' >/dev/null || git merge-base --is-ancestor '@{u}' HEAD \
    || die "the branch is behind origin; pull first"
fi
git rev-parse -q --verify "refs/tags/$TAG" >/dev/null && die "tag $TAG exists already"
grep -q "^## \[$V\]" CHANGELOG.md || die "CHANGELOG.md has no \"## [$V]\" section"
if [ "$DRY" = 0 ]; then
  command -v gh >/dev/null || die "the GitHub CLI (gh) is required"
  gh auth status >/dev/null 2>&1 || die "gh is not signed in (gh auth login)"
  gh release view "$TAG" -R "$REPO" >/dev/null 2>&1 && die "release $TAG exists on GitHub already"
fi
# Newest: a stable version above every stable version released so far. Only that
# one takes the install links in the docs, the "Latest" mark and the `latest` tag.
NEWEST=0
if [[ "$V" != *-* ]]; then
  top=$({ git tag -l 'v[0-9]*' | grep -v -- - || true; echo "$TAG"; } | sort -V | tail -n 1)
  [ "$top" = "$TAG" ] && NEWEST=1
fi
echo "releasing $TAG from $(git rev-parse --short HEAD) on $(git rev-parse --abbrev-ref HEAD)"

# The tree is clean here, so putting these back on exit loses nothing. After the
# release commit it changes nothing.
VERSION_FILES=(src/syntasks/__init__.py README.md docs/getting-started/install.md)
smoke="" notes=""
cleanup() {
  git checkout -q HEAD -- "${VERSION_FILES[@]}"
  rm -rf ${smoke:+"$smoke"} ${notes:+"$notes"}
}
trap cleanup EXIT

step "Version"
sed -i -E "s/^__version__ = \".*\"/__version__ = \"$PYV\"/" src/syntasks/__init__.py
grep -q "^__version__ = \"$PYV\"$" src/syntasks/__init__.py || die "could not set __version__ in src/syntasks/__init__.py"
if [ "$NEWEST" = 1 ]; then
  sed -i -E "s#releases/download/v[0-9][^/[:space:]]*/syntasks-[0-9][^/[:space:]\"']*-py3-none-any\.whl#releases/download/$TAG/syntasks-$PYV-py3-none-any.whl#g" \
    README.md docs/getting-started/install.md
  echo "version and install links set to $V"
else
  echo "version set to $V (not the newest stable release, so the install links stay)"
fi

if [ "$TESTS" = 1 ]; then
  step "Tests"
  uv sync --all-extras
  uv run ruff check src tests examples test-preview
  uv run ruff format --check src tests examples test-preview
  uv run mypy src tests
  uv run pytest -q -n auto
fi

step "Build"
rm -rf dist
uv build
uvx twine check dist/*
# The same sdist under a name without a version, for the "latest" download link.
# (A wheel's name must carry its version, so it cannot be one.)
cp dist/"syntasks-$PYV.tar.gz" dist/syntasks.tar.gz
(cd dist && sha256sum ./*.whl ./*.tar.gz | sed 's| \./| |' > SHA256SUMS)
ls dist/"syntasks-$PYV-py3-none-any.whl" >/dev/null || die "the wheel is not version $PYV"

# Smoke test: the wheel alone, in an empty environment, must install with no
# other packages and run (the core depends only on the standard library).
step "Smoke test"
smoke=$(mktemp -d)
uv venv -q "$smoke/venv"
uv pip install -q --python "$smoke/venv/bin/python" dist/"syntasks-$PYV-py3-none-any.whl"
installed=$(uv pip list --python "$smoke/venv/bin/python" --format freeze | cut -d= -f1)
[ "$installed" = "syntasks" ] || die "the wheel pulled in other packages: $(echo $installed | tr '\n' ' ')"
(cd "$smoke" && venv/bin/python -I -c "
import syntasks
assert syntasks.__version__ == '$PYV', syntasks.__version__
assert syntasks.__file__.startswith('$smoke'), syntasks.__file__
") || die "the installed wheel does not import as version $PYV from the venv"
(cd "$smoke" && venv/bin/syntasks --version >/dev/null && venv/bin/syntasks run --help >/dev/null) \
  || die "the installed wheel's syntasks command fails"
echo "ok: syntasks $PYV installs alone and runs"

# Release notes: the CHANGELOG section, then how to install.
notes=$(mktemp)
awk -v v="$V" 'index($0, "## [" v "]") == 1 {on=1; next} on && /^## \[/ {exit} on' CHANGELOG.md > "$notes"
cat >> "$notes" <<EOF

## Install

\`\`\`sh
pip install "syntasks @ https://github.com/$REPO/releases/download/$TAG/syntasks-$PYV-py3-none-any.whl"
\`\`\`

No dependencies are needed. Optional extras: \`metrics\`, \`opentelemetry\`, \`reload\`, \`orjson\`, \`msgpack\`, \`cbor\`, \`uv\`.
Docs: https://github.com/$REPO/tree/$TAG/docs. Checksums are in \`SHA256SUMS\`.

Always the newest release (pin the version above in real projects):

\`\`\`sh
pip install --upgrade "syntasks @ https://github.com/$REPO/releases/latest/download/syntasks.tar.gz"
\`\`\`
EOF

if [ "$DRY" = 1 ]; then
  step "Dry run: dist/ is ready; not tagging or publishing"
  cat "$notes"; exit 0
fi

step "Tag and publish"
flags=()
if [[ "$V" == *-* ]]; then flags+=(--prerelease)
elif [ -z "$DRAFT" ]; then
  if [ "$NEWEST" = 1 ]; then flags+=(--latest); else flags+=(--latest=false); fi
fi
git add "${VERSION_FILES[@]}"
git diff --cached --quiet || git commit --quiet -m "release: $TAG"
git tag -a "$TAG" -m "SynTasks $TAG"
git push --atomic origin HEAD "$TAG"
gh release create "$TAG" -R "$REPO" --verify-tag --title "SynTasks $TAG" --notes-file "$notes" \
  "${flags[@]}" $DRAFT dist/*

# Moved only once the release exists, so `latest` never points at an unpublished one.
if [ "$NEWEST" = 1 ] && [ -z "$DRAFT" ]; then
  git tag -f latest "$TAG^{commit}"
  git push --quiet --force origin refs/tags/latest
  echo "latest -> $TAG"
elif [ "$NEWEST" = 1 ]; then
  echo "Draft: after publishing it, move the tag with:"
  echo "  git tag -f latest '$TAG^{commit}' && git push --force origin refs/tags/latest"
fi
echo
echo "Published https://github.com/$REPO/releases/tag/$TAG"
