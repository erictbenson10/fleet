#!/usr/bin/env bash
# Build the fleet-pod sandbox image (cornerstone/fleet#51). Run as root on the
# fleet node:
#
#   bash deploy/pod/build-pod-image.sh              # build + verify, tag from VERSION
#   TAG=fleet-pod:2 bash deploy/pod/build-pod-image.sh
#   VERIFY_ONLY=1 bash deploy/pod/build-pod-image.sh
#
# The tag it produces is what `sandbox.image` in config.yaml must name. Bump
# deploy/pod/VERSION in the same commit as any Dockerfile change: pods are
# recreated per attempt, so a new tag rolls out on the next admit with no
# restart, and an unchanged tag means an unchanged pod.
#
# Idempotent: docker's layer cache makes a re-run cheap, and the verify step at
# the end runs either way, so this doubles as the post-deploy smoke check.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VERSION="$(tr -d '[:space:]' < "${HERE}/VERSION")"
TAG="${TAG:-fleet-pod:${VERSION}}"
DOCKER="${DOCKER:-docker}"

log() { echo "[build-pod] $(date '+%H:%M:%S') $*"; }
die() { echo "[build-pod] ERROR: $*" >&2; exit 1; }

command -v "$DOCKER" >/dev/null 2>&1 \
  || die "$DOCKER not found. On CT 100 this needs the nesting=1,keyctl=1 features and an ext4 /var/lib/docker (see deploy/pod/SANDBOX_ALGORITHM.md)."
"$DOCKER" info >/dev/null 2>&1 || die "$DOCKER is installed but the daemon is not reachable (systemctl status docker)."

# The image's agent uid/gid must match this host's, or the bind-mounted
# workspace the runner chowns is unwritable inside the pod. Read it, never
# assume it: a rebuilt CT can renumber the user.
AGENT_UID="${AGENT_UID:-$(id -u agent 2>/dev/null || echo 999)}"
AGENT_GID="${AGENT_GID:-$(id -g agent 2>/dev/null || echo 991)}"

if [ -z "${VERIFY_ONLY:-}" ]; then
  log "building ${TAG} (agent ${AGENT_UID}:${AGENT_GID})"
  TAG="$TAG" DOCKER="$DOCKER" python3 "${HERE}/source/build.py"
fi

# ------------------------------------------------------------------- verify
# Every path here is one the sentinel will use verbatim. A pod that builds but
# puts node somewhere else fails at admit with a useless "no such file", so the
# assertions are on the *contract*, not on "did the build exit 0".
log "verifying ${TAG}"
run() { "$DOCKER" run --rm --entrypoint "" "$TAG" "$@"; }

[ "$(run id -u)" = "$AGENT_UID" ] || die "image runs as uid $(run id -u), expected ${AGENT_UID}"
[ "$(run id -g)" = "$AGENT_GID" ] || die "image runs as gid $(run id -g), expected ${AGENT_GID}"
run test -x /usr/local/node-22/bin/node            || die "missing /usr/local/node-22/bin/node (harness.dsh.node)"
run test -x /opt/fleet/dsh/node_modules/.bin/dsh   || die "missing /opt/fleet/dsh/node_modules/.bin/dsh (harness.dsh.bin)"
for bin in git uv python3 jq rg zstd make npm; do
  run sh -c "command -v $bin >/dev/null" || die "missing $bin"
done
# The baseline test toolchain a repo's own command needs: bugfix-testbed runs
# `python3 -m pytest`, corner runs `uv run pytest` and `npm test` (#90). A
# 127 here reads as "the tests failed" inside an attempt, so it is asserted
# like every other contract path, not assumed from the layer.
run python3 -m pytest --version >/dev/null || die "missing python3 -m pytest"

# uv's default interpreter must be the 3.12 CI runs, not the base image's 3.13:
# a repo whose dev extras carry cp312-only wheels (fleet's pgserver) cannot
# resolve a 3.13 venv, and `uv run pytest` then breaks in an ad-hoc tool env
# (#238). The first check fails if the managed 3.12 is missing or unreadable by
# the agent uid; the second asserts on the outcome uv actually picks.
# LOCKSTEP: /usr/local/uv-python is the image's UV_PYTHON_INSTALL_DIR.
run sh -c 'uv python find 3.12' | grep -q '/usr/local/uv-python/' \
  || die "managed CPython 3.12 is not resolvable from the image's UV_PYTHON_INSTALL_DIR"
# Repos may pin another Python. Its download, lock and extraction directories
# must be writable by the image's agent user, not just readable after root's
# initial 3.12 install. Probe the actual permission without a network download.
run sh -c 'set -e; probe="$(mktemp -d "$UV_PYTHON_INSTALL_DIR/.fleet-write-check.XXXXXX")"; rmdir "$probe"' \
  || die "the agent cannot install a pinned Python into UV_PYTHON_INSTALL_DIR"
# `python -V` writes the version to stderr, so the capture must be 2>&1, and
# the pattern must be a *prefix* glob: a full-match "Python 3.12." (or a
# 2>/dev/null capture) reports "none" on a correct image and dies the deploy.
DEFAULT_PY="$(run sh -c 'uv run --no-project python -V' 2>&1 || true)"
case "${DEFAULT_PY}" in
  "Python 3.12."*) ;;
  *) die "uv's default interpreter is ${DEFAULT_PY:-none}, expected Python 3.12 (match CI)" ;;
esac

# The pod must carry no fleet credential or source. This is the acceptance
# criterion "the pod holds no credential that can merge a PR or reach prod",
# checked at the image layer where it is cheap; the runner checks the env too.
for forbidden in /opt/fleet/.env /opt/fleet/config.yaml /opt/fleet/.venv /opt/fleet/src /root/.ssh; do
  if run test -e "$forbidden" 2>/dev/null; then die "image leaks ${forbidden} into the pod"; fi
done

# The browser is verified by *launching* it as the pod's own uid, not by
# checking that a file exists. The failure this guards is permissions, not
# absence: the install layer runs as root, so a browser left readable only by
# root is present, correct, and unusable by every pod that will ever run.
# `chrome-linux*`, not `chrome-linux`: Playwright renamed the directory to
# `chrome-linux64` (it is arch-suffixed now), so the old glob matched nothing
# against a browser that was present, correct and executable — which failed
# every deploy and rolled the node back.
CHROME="$(run sh -c 'ls -d "$PLAYWRIGHT_BROWSERS_PATH"/chromium-*/chrome-linux*/chrome 2>/dev/null | head -1' || true)"
[ -n "$CHROME" ] || die "no chromium under PLAYWRIGHT_BROWSERS_PATH — a pod cannot work a UI issue"
run sh -c "\"$CHROME\" --version" >/dev/null 2>&1 || die "chromium is present but the agent uid cannot execute it"

log "node   $(run node --version)"
log "chrome $(run sh -c "\"$CHROME\" --version" 2>/dev/null || echo '(no --version)')"
log "dsh    $(run /usr/local/node-22/bin/node /opt/fleet/dsh/node_modules/.bin/dsh --version 2>/dev/null || echo '(no --version)')"
log "uv     $(run uv --version)"
log "python $(run sh -c 'uv run --no-project python -V' 2>&1 || echo '(no default)')"
log "OK — ${TAG} satisfies the sentinel's path contract"
echo "$TAG"
