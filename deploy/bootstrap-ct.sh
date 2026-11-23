#!/usr/bin/env bash
# One-shot bootstrap for the `fleet` LXC — steps 2–8 of deploy/pct-create.md,
# idempotent, run as root INSIDE the freshly created container:
#
#   pct push 100 deploy/bootstrap-ct.sh /root/bootstrap-ct.sh
#   pct exec 100 -- env GITEA_TOKEN=<bot token> BRANCH=master bash /root/bootstrap-ct.sh
#
# (the repo is private, so curl-ing the raw file without a token 404s — push the
# file in). Re-running is safe: every step checks before it changes anything.
#
# Env:
#   GITEA_TOKEN         required — the claude-bot token fleetd uses (never printed)
#   FLEET_REVIEWER_TOKEN optional — a token for pr-review-prep-agent (write:repository).
#                       Without it the critic's approval never reaches Gitea and protected
#                       branches refuse the merge, 405 "Does not have enough approvals" (#247).
#                       It must be a DIFFERENT account than GITEA_TOKEN's: Gitea forbids self-approval.
#   FLEET_MERGER_TOKEN  optional — a token for pr-merge-agent (write:repository).
#                       Needed where the protected branch has a merge whitelist that the
#                       author bot is not on, or the merge is refused 405 "User not allowed
#                       to merge PR". A THIRD account, distinct from author and reviewer.
#   BRANCH              git ref to check out (default master; feat/phase1 before PR #1 merges)
#   REPOS               YAML list for config.yaml `repos:` (default: shadow = [cornerstone/bugfix-testbed])
#   TRIGGER             trigger label (default: shadow = fleet; cutover = bug)
#   IC_MODEL / IC_ENDPOINT   fleet.models seed (default Qwen3.8-27B-FP8 @ http://10.0.3.31:8001)
#   NODE_VERSION        default v22.23.2 (dsh needs >= 22.15)
#   DSH_VERSION         default 0.1.1-rc.2 (the version 101's agent-dispatch runs)
set -euo pipefail

: "${GITEA_TOKEN:?GITEA_TOKEN is required (repo-scoped claude-bot token)}"
BRANCH="${BRANCH:-master}"
REPOS="${REPOS:-[cornerstone/bugfix-testbed]}"   # SHADOW default: never corner/fleet while agent-dispatch owns them
TRIGGER="${TRIGGER:-fleet}"                        # SHADOW default: a label only fleetd reacts to (cutover flips it to bug)
IC_MODEL="${IC_MODEL:-Qwen3.8-27B-FP8}"
IC_ENDPOINT="${IC_ENDPOINT:-http://10.0.3.31:8001}"
IC_CTX="${IC_CTX:-262144}"
NODE_VERSION="${NODE_VERSION:-v22.23.2}"
DSH_VERSION="${DSH_VERSION:-0.1.1-rc.2}"
# The repo is private: clone and fetch with the bot token embedded in the origin
# URL (the pattern corner's CI uses). /opt/fleet is fleet:fleet, mode 0750 below.
REPO_URL="${REPO_URL:-https://${GITEA_TOKEN}@git.example.internal/cornerstone/fleet.git}"

log() { echo "[bootstrap] $(date '+%H:%M:%S') $*"; }

# ---------------------------------------------------------------- 2. packages
log "apt packages"
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
# Debian 12 (bookworm) ships PostgreSQL 15; the schema is plain IF NOT EXISTS SQL
# and needs no 16-only feature. pct-create.md's "postgresql-16" predates the
# template choice.
# tmux: `fleet run --interactive` hosts a pod in a tmux session and
# `fleet attach` joins it. Without it an interactive pod cannot start at all.
apt-get install -y -qq curl git build-essential ca-certificates gnupg xz-utils zstd \
  postgresql postgresql-contrib sudo tmux >/dev/null
systemctl enable --now postgresql >/dev/null

PG_VER="$(ls /etc/postgresql | sort -V | tail -1)"
PG_HBA="/etc/postgresql/${PG_VER}/main/pg_hba.conf"
if ! sudo -u postgres psql -Atc "select 1 from pg_roles where rolname='fleet'" | grep -q 1; then
  sudo -u postgres createuser fleet
fi
# ENCODING/TEMPLATE are not optional. `createdb fleet` inherits template1, and on
# a container whose locale was never generated that template is SQL_ASCII — which
# accepts the schema and then throws UntranslatableCharacterError the first time a
# pod writes an emoji, killing the reconcile loop far from the cause. template0 +
# an explicit UTF8/C.UTF-8 is the only shape `fleet db migrate` will accept.
if ! sudo -u postgres psql -Atc "select 1 from pg_database where datname='fleet'" | grep -q 1; then
  sudo -u postgres psql -v ON_ERROR_STOP=1 -c \
    "CREATE DATABASE fleet OWNER fleet ENCODING 'UTF8' LC_COLLATE 'C.UTF-8' LC_CTYPE 'C.UTF-8' TEMPLATE template0"
fi
DB_ENCODING="$(sudo -u postgres psql -Atc "select pg_encoding_to_char(encoding) from pg_database where datname='fleet'")"
if [ "$DB_ENCODING" != "UTF8" ]; then
  log "WARNING: the fleet database is ${DB_ENCODING}, not UTF8 - 'fleet db migrate' will refuse it."
  log "         Recreate it (this drops the ledger): sudo -u postgres dropdb fleet, then re-run this script."
fi
# pg_url is postgresql://fleet@localhost:5432/fleet (TCP, no password): trust
# the fleet role on loopback only. Everything else keeps the distro defaults.
if ! grep -q '^host  *fleet  *fleet  *127.0.0.1/32  *trust' "$PG_HBA"; then
  sed -i '/^# TYPE  DATABASE/a host    fleet           fleet           127.0.0.1/32            trust\nhost    fleet           fleet           ::1/128                 trust' "$PG_HBA"
  systemctl reload postgresql
fi

# ------------------------------------------------------------------ 3. node 22
if [ ! -x /usr/local/node-22/bin/node ] || [ "$(/usr/local/node-22/bin/node --version)" != "$NODE_VERSION" ]; then
  log "node ${NODE_VERSION}"
  mkdir -p /usr/local/node-22
  curl -fsSL "https://nodejs.org/dist/${NODE_VERSION}/node-${NODE_VERSION}-linux-x64.tar.xz" \
    | tar -xJ --strip-components=1 -C /usr/local/node-22
fi
ln -sf /usr/local/node-22/bin/node /usr/local/bin/node
ln -sf /usr/local/node-22/bin/npm /usr/local/bin/npm
# `fleet graph` opens Cosmo (terminal graph viewer); idempotent, pinned by npm's own lock.
if [ ! -x /usr/local/node-22/bin/cosmo ]; then
  log "cosmo-flow (fleet graph)"
  /usr/local/node-22/bin/npm i -g cosmo-flow >/dev/null
fi
ln -sf /usr/local/node-22/bin/cosmo /usr/local/bin/cosmo
ln -sf /usr/local/node-22/bin/npx /usr/local/bin/npx

# --------------------------------------------------------------------- 4. users
id fleet >/dev/null 2>&1 || useradd -m -s /bin/bash fleet
# `agent` is the uid deploy/fleetd.service reserves for per-pod privilege drop.
# v1's DshHarness spawns pods with a plain create_subprocess_exec (no uid change),
# so pods run as fleetd's own uid today; the account exists so the switch later
# is one line in the harness, not a provisioning change.
id agent >/dev/null 2>&1 || useradd -r -m -d /var/lib/agent -s /usr/sbin/nologin agent
mkdir -p /var/lib/fleet/work /opt/fleet
chown fleet:fleet /var/lib/fleet /var/lib/fleet/work

# ------------------------------------------------------------------------ 5. uv
if ! command -v uv >/dev/null 2>&1; then
  log "uv"
  # System-wide: the deploy job runs `uv sync` as root through `pct exec`, and
  # the service runs /opt/fleet/.venv/bin/fleetd — both need uv on root's PATH.
  curl -LsSf https://astral.sh/uv/install.sh | UV_INSTALL_DIR=/usr/local/bin sh >/dev/null
fi

# ------------------------------------------------------------------ 6. repo/app
if [ ! -d /opt/fleet/.git ]; then
  log "clone cornerstone/fleet @ ${BRANCH}"
  rm -rf /opt/fleet && git clone -q "$REPO_URL" /opt/fleet
fi
cd /opt/fleet
git remote set-url origin "$REPO_URL"   # the deploy job's `git fetch` needs it too
chmod 750 /opt/fleet
git fetch -q origin
git checkout -q "$BRANCH"
git pull -q --ff-only origin "$BRANCH" 2>/dev/null || true
log "uv sync"
uv sync -q

# dsh: same package and version as 101's agent-dispatch install.
# NODE_OPTIONS: the default heap is not enough for this dependency tree — the
# install OOMs ("JavaScript heap out of memory") part way through on a 8G CT.
if [ ! -x /opt/fleet/dsh/node_modules/.bin/dsh ]; then
  log "dsh ${DSH_VERSION}"
  mkdir -p /opt/fleet/dsh
  NODE_OPTIONS=--max-old-space-size=6144 npm i --silent --prefix /opt/fleet/dsh "@deepseek-ai/dsh@${DSH_VERSION}"
fi

# pnpm: `dsh plugin add` shells out to it. Not a dsh dependency — it has to be
# on PATH before the template home below can be built.
if ! command -v pnpm >/dev/null 2>&1; then
  log "pnpm"
  NODE_OPTIONS=--max-old-space-size=6144 npm i -g --silent pnpm
  ln -sf /usr/local/node-22/bin/pnpm /usr/local/bin/pnpm
fi

# ------------------------------------------------------- 6b. dsh template home
#
# Every pod gets its own DSH_HOME, but a *profile* is provisioning: its plugin
# bundles are a one-time root install that needs pnpm and the network, and the
# `@deepseek-ai/dsh-mcp-client` package (how fleet-mcp reaches dsh — there is no
# `mcpServers` settings key) is installed into the profile, not per attempt. So
# it is built once here and the sentinel copies it per attempt, writing only
# settings.yaml and profiles/headless/cordis.patch.yml on top.
# Matches `harness.dsh.template_home` in config.yaml; the sentinel fails the
# attempt with failure_class=harness if the plugin below is not present.
DSH_TEMPLATE="${DSH_TEMPLATE:-/opt/fleet/dsh-home-template}"
DSH_BIN=/opt/fleet/dsh/node_modules/.bin/dsh
DSH_PROFILE_DIR="${DSH_TEMPLATE}/profiles/headless"
mkdir -p "$DSH_TEMPLATE"
if [ ! -d "$DSH_PROFILE_DIR" ]; then
  log "dsh template home: materialising the headless profile (bundles)"
  DSH_HOME="$DSH_TEMPLATE" /usr/local/node-22/bin/node "$DSH_BIN" plugin --profile headless list >/dev/null
fi
# `dsh plugin add` reports this package as "installed as a plain dependency, not
# a profile layer" (it ships no dsh.bundle), so it shows up in the profile's
# package.json / node_modules and NEVER in cordis.yml. Check where it lands.
if [ ! -d "${DSH_PROFILE_DIR}/node_modules/@deepseek-ai/dsh-mcp-client" ] \
   && ! grep -q '"@deepseek-ai/dsh-mcp-client"' "${DSH_PROFILE_DIR}/package.json" 2>/dev/null; then
  log "dsh template home: plugin add @deepseek-ai/dsh-mcp-client"
  DSH_HOME="$DSH_TEMPLATE" /usr/local/node-22/bin/node "$DSH_BIN" \
    plugin --profile headless add @deepseek-ai/dsh-mcp-client
fi
# The interactive profile (`fleet run --interactive`). `headless` answers one
# task and exits, so it is not something a human can attach to and type at;
# `tui` is dsh's terminal UI. Same two provisioning steps as above, and a
# failure here is not fatal: headless pods — every automatic run — do not need it.
DSH_TUI_PROFILE="${DSH_TUI_PROFILE:-tui}"
DSH_TUI_DIR="${DSH_TEMPLATE}/profiles/${DSH_TUI_PROFILE}"
if [ ! -d "$DSH_TUI_DIR" ]; then
  log "dsh template home: materialising the ${DSH_TUI_PROFILE} profile (interactive pods)"
  DSH_HOME="$DSH_TEMPLATE" /usr/local/node-22/bin/node "$DSH_BIN" \
    plugin --profile "$DSH_TUI_PROFILE" list >/dev/null \
    || log "WARN: could not materialise the ${DSH_TUI_PROFILE} profile; fleet run --interactive will fail"
fi
if [ -d "$DSH_TUI_DIR" ] \
   && [ ! -d "${DSH_TUI_DIR}/node_modules/@deepseek-ai/dsh-mcp-client" ] \
   && ! grep -q '"@deepseek-ai/dsh-mcp-client"' "${DSH_TUI_DIR}/package.json" 2>/dev/null; then
  log "dsh template home: plugin add @deepseek-ai/dsh-mcp-client (${DSH_TUI_PROFILE})"
  DSH_HOME="$DSH_TEMPLATE" /usr/local/node-22/bin/node "$DSH_BIN" \
    plugin --profile "$DSH_TUI_PROFILE" add @deepseek-ai/dsh-mcp-client \
    || log "WARN: fleet-mcp will be invisible to interactive dsh pods"
fi

# The sentinel owns settings.yaml — a stale one in the template would be copied
# over every pod's generated file's directory and confuse the next operator.
rm -f "${DSH_TEMPLATE}/settings.yaml"
# Pods run as `agent` (deploy/fleetd.service): it must be able to read the
# profile and write session logs. Nothing else in the template is writable.
mkdir -p "${DSH_TEMPLATE}/sessions"
chown -R agent:agent "${DSH_TEMPLATE}/sessions" "${DSH_TEMPLATE}/profiles"

if [ ! -f /opt/fleet/config.yaml ]; then
  log "config.yaml from config.example.yaml"
  cp config.example.yaml config.yaml
  python3 - "$REPOS" "$TRIGGER" <<'PY'
import re, sys
repos = sys.argv[1]
p = "/opt/fleet/config.yaml"
s = open(p).read()
s = re.sub(r"^repos:.*$", f"repos: {repos}", s, count=1, flags=re.M)
trigger = sys.argv[2] if len(sys.argv) > 2 else "fleet"
s = re.sub(r"^(\s*trigger:).*$", rf"\1 [{trigger}]", s, count=1, flags=re.M)
s = re.sub(r"name: fleet-1", "name: fleet", s, count=1)
open(p, "w").write(s)
PY
fi

if [ ! -f /opt/fleet/.env ]; then
  log ".env (tokens are written, never echoed)"
  ADMIN="$(head -c 32 /dev/urandom | base64 | tr -d '/+=' | head -c 40)"
  umask 077
  cat > /opt/fleet/.env <<EOF
GITEA_TOKEN=${GITEA_TOKEN}
FLEET_REVIEWER_TOKEN=${FLEET_REVIEWER_TOKEN:-}
FLEET_MERGER_TOKEN=${FLEET_MERGER_TOKEN:-}
FLEET_ADMIN_TOKEN=${ADMIN}
FLEET_PG_URL=postgresql://fleet@localhost:5432/fleet
FLEET_CONFIG=/opt/fleet/config.yaml
EOF
  umask 022
fi
chmod 600 /opt/fleet/.env
chown -R fleet:fleet /opt/fleet

log "db migrate"
set -a; . /opt/fleet/.env; set +a
uv run fleet db migrate

# fleet.models: the IC row admission leases against (RUNBOOK "Change the served model").
sudo -u postgres psql -q -d fleet <<SQL
INSERT INTO fleet.models (name, endpoint, tier, ctx_tokens, caps)
VALUES ('${IC_MODEL}', '${IC_ENDPOINT}', 'ic', ${IC_CTX}, '{tools}')
ON CONFLICT (name) DO UPDATE SET endpoint = EXCLUDED.endpoint, ctx_tokens = EXCLUDED.ctx_tokens;
SQL

# ------------------------------------------------------------------- 7. service
log "fleetd.service"
python3 /opt/fleet/deploy/rollout.py --install-service
systemctl enable fleetd >/dev/null
systemctl restart fleetd

# journald cap (cornerstone/fleet#178): fleetd writes a JSON line to the journal
# on every tick, and a chatty logger at debug once grew it to 3.1 GB on the gated
# root — enough to trip node.disk_max and stall admission for 33 h. The drop-in
# caps the whole journal at 500M so a logger can never do that again. Applied by
# restarting systemd-journald; skipped when the file is already in place.
if ! cmp -s /opt/fleet/deploy/journald-fleet.conf /etc/systemd/journald.conf.d/fleet.conf; then
  log "journald cap (SystemMaxUse=500M)"
  install -d /etc/systemd/journald.conf.d
  install -m0644 /opt/fleet/deploy/journald-fleet.conf /etc/systemd/journald.conf.d/fleet.conf
  systemctl restart systemd-journald
fi

# -------------------------------------------------------------------- 8. verify
log "waiting for fleetd"
ok=0
for _ in $(seq 1 12); do
  if uv run fleet status --json 2>/dev/null | grep -Eq '"ok": *true'; then ok=1; break; fi
  sleep 5
done
if [ "$ok" != 1 ]; then
  echo "[bootstrap] fleet status did not come up; last journal lines:" >&2
  journalctl -u fleetd -n 40 --no-pager >&2 || true
  exit 1
fi
uv run fleet-mcp --selftest
git rev-parse HEAD > /opt/fleet/.last-good-sha

cat <<EOF

[bootstrap] done.
  fleetd:      $(systemctl is-active fleetd)   (journalctl -u fleetd -f)
  checkout:    $(git rev-parse --short HEAD) on ${BRANCH}
  repos:       ${REPOS}
  trigger:     ${TRIGGER}
  ic model:    ${IC_MODEL} -> ${IC_ENDPOINT}
  dsh template: ${DSH_TEMPLATE} (copied into every pod's DSH_HOME)
  admin token: /opt/fleet/.env FLEET_ADMIN_TOKEN (needed by the write endpoints on :8300)

Next: hand FLEET_CTID + FLEET_SSH_KEY to the repo's Actions secrets so the
ci.yml deploy job takes over on the next master push; label agent-ready issues
'bug' to dispatch them.
EOF
