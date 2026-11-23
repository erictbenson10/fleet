# Provisioning a `fleet` host (Proxmox LXC example)

This is a by-hand recipe; nothing here is automated by CI. It was written for an
unprivileged Proxmox LXC, but steps 2–8 apply to any Debian host or VM.
`deploy/bootstrap-ct.sh` is an idempotent script that performs steps 2–8 in one
shot; the manual steps below are the reference for what it does.

The host needs network reach to: your Git forge (Gitea), the model endpoints
listed under `model_plane` in `config.yaml`, and optionally Loki for event
shipping (see `docs/RUNBOOK.md`). If the host's network cannot reach one of
these directly, a relay on another host works (`deploy/fleet-loki-relay.service`
is an example).

## 1. Create the container

```bash
# on the Proxmox host; <CTID>, <IP>, <GATEWAY>, <DNS> and <SEARCHDOMAIN> are yours
pveam download local debian-12-standard_12.12-1_amd64.tar.zst
pct create <CTID> local:vztmpl/debian-12-standard_12.12-1_amd64.tar.zst \
  --hostname fleet --unprivileged 1 --onboot 1 --cores 4 --memory 8192 --swap 2048 \
  --rootfs <STORAGE>:60 \
  --net0 name=eth0,bridge=vmbr0,firewall=1,ip=<IP>/24,gw=<GATEWAY> \
  --nameserver <DNS> --searchdomain <SEARCHDOMAIN> --features nesting=1
pct start <CTID>

# steps 2–8 in one go (GITEA_TOKEN is the bot account's token)
pct push <CTID> deploy/bootstrap-ct.sh /root/bootstrap-ct.sh
pct exec <CTID> -- env GITEA_TOKEN=<bot token> BRANCH=master bash /root/bootstrap-ct.sh
```

## 2. Base packages (inside the container)

```bash
apt-get update
apt-get install -y curl git build-essential ca-certificates gnupg \
  postgresql-16 postgresql-contrib-16

systemctl enable --now postgresql
sudo -u postgres createuser fleet
sudo -u postgres createdb fleet -O fleet
```

The schema was built and tested against PostgreSQL 16 (from the PGDG
repository). `bootstrap-ct.sh` picks the highest installed `/etc/postgresql/*`,
so check `psql -V` after provisioning.

## 3. Node 22 (dsh requires >= 22.15)

```bash
mkdir -p /usr/local/node-22
curl -fsSL https://nodejs.org/dist/vX.Y.Z/node-vX.Y.Z-linux-x64.tar.xz | tar -xJ --strip-components=1 -C /usr/local/node-22
ln -sf /usr/local/node-22/bin/node /usr/local/bin/node
ln -sf /usr/local/node-22/bin/npm  /usr/local/bin/npm
node --version   # confirm >= 22.15
```

## 4. Users

```bash
useradd -m -s /bin/bash fleet    # runs fleetd's EnvironmentFile / owns /opt/fleet
useradd -r -m -d /var/lib/agent -s /usr/sbin/nologin agent   # per-pod harness uid
mkdir -p /var/lib/fleet /opt/fleet
chown fleet:fleet /var/lib/fleet /opt/fleet
```

## 5. dsh install

```bash
mkdir -p /opt/fleet/dsh
NODE_OPTIONS=--max-old-space-size=6144 npm i @deepseek-ai/dsh --prefix /opt/fleet/dsh
```

- `npm i` can run out of memory at the default Node heap; the larger
  `--max-old-space-size` gets it through (`bootstrap-ct.sh` sets it).
- **Profile bundles are a one-time root install.** Run the dsh profile setup
  once as root, then `chown -R agent:agent` the resulting `sessions/` and
  `profiles/` directories so per-pod runs (which execute as `agent`, see
  `deploy/fleetd.service`) can write session logs and read the profile.
- **`DSH_PERMISSION_MODE=danger-full-access` is required** in an unprivileged
  LXC; fleetd sets it per pod (`harness.dsh` config).
- fleet-mcp reaches dsh as a plugin instance, not an `mcpServers` key. Install
  it into the shared profile template once, as root (dsh shells out to pnpm):

  ```bash
  npm i -g pnpm
  DSH_HOME=/opt/fleet/dsh-home-template /usr/local/node-22/bin/node \
    /opt/fleet/dsh/node_modules/.bin/dsh plugin --profile headless list      # materialise the profile
  DSH_HOME=/opt/fleet/dsh-home-template /usr/local/node-22/bin/node \
    /opt/fleet/dsh/node_modules/.bin/dsh plugin --profile headless add @deepseek-ai/dsh-mcp-client
  ```

  `/opt/fleet/dsh-home-template` (`harness.dsh.template_home`) is the profile
  every pod is copied from. Leave no `settings.yaml` in it: the sentinel
  generates one per attempt.

## 6. Repo + app

```bash
git clone <your git URL>/fleet.git /opt/fleet
chown -R fleet:fleet /opt/fleet
su fleet -c 'cd /opt/fleet && curl -LsSf https://astral.sh/uv/install.sh | sh'
su fleet -c 'cd /opt/fleet && ~/.local/bin/uv sync'

cp /opt/fleet/config.example.yaml /opt/fleet/config.yaml
# edit config.yaml: node.name, gitea.url, model_plane endpoints, repos list

# FLEET_ADMIN_TOKEN gates every write on the HTTP API (answer, eject, policy,
# pause, route). Without it the API fails closed and the whole write surface is
# dead — `fleet answer`, `fleet eject` and `fleet pause` over HTTP all 401, and
# fleetd says so at startup. Generate it here rather than inventing one by hand.
cat > /opt/fleet/.env <<EOF
GITEA_TOKEN=<bot token, repo-scoped, see config.example.yaml gitea.token_env>
FLEET_PG_URL=postgresql://fleet@localhost:5432/fleet
FLEET_ADMIN_TOKEN=$(openssl rand -hex 24)
EOF
chmod 600 /opt/fleet/.env
chown fleet:fleet /opt/fleet/.env

# Keep a copy where the operator's CLI can find it (`fleet --url ... ` writes).
grep FLEET_ADMIN_TOKEN /opt/fleet/.env

su fleet -c 'cd /opt/fleet && .venv/bin/fleet db migrate'
```

## 7. Service

```bash
cp /opt/fleet/deploy/fleetd.service /etc/systemd/system/fleetd.service
systemctl daemon-reload
systemctl enable --now fleetd
systemctl status fleetd
```

`deploy/fleetd.service` runs as root with `ProtectSystem=strict` and drops
each harness pod to uid `agent` — see the comment block in that file for why.

## 8. Verify

```bash
su fleet -c 'cd /opt/fleet && .venv/bin/fleet status'
```

Then wire CI (the `deploy` job in `.gitea/workflows/ci.yml`, `needs: fleet-ci`,
master pushes only). It SSHes to the Proxmox host (`HYPERVISOR` in the workflow)
and drives the container with `pct exec $FLEET_CTID`. It needs two repository
Actions secrets: `FLEET_CTID` (the container id) and `FLEET_SSH_KEY` (a
dedicated private key authorized for root on the Proxmox host). Secret names
must not start with `GITEA_` (Gitea rejects them).

A `pct exec … bash -lc` does not source `/etc/environment`: every step must
`set -a; . /opt/fleet/.env; set +a` first, or `fleet` exits with "this command
needs a database" (`--pg`/`FLEET_PG_URL` is the only way to name the ledger).
