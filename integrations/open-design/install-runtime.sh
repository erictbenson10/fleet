#!/usr/bin/env bash
# Run on the Fleet host. The tarball is built from the pinned OpenDesign Gitea checkout.
set -euo pipefail
package=${1:?usage: install-runtime.sh /path/to/open-design-dsh-runtime-0.1.0.tgz}
runtime=${OPEN_DESIGN_DSH_RUNTIME:-/opt/fleet/open-design-dsh-runtime}
profile_home=${OPEN_DESIGN_DSH_HOME:-/opt/fleet/open-design-dsh-home}
export PATH=/usr/local/node-22/bin:/usr/local/bin:/usr/bin:/bin

# OpenDesign's generation-1 companion is compatible with this release. Fleet's
# newer source-built coding runtime continues serving its existing workflows.
mkdir -p "$runtime"
npm install --prefix "$runtime" --save-exact @deepseek-ai/dsh@0.1.2-rc.1
export DSH_HOME="$profile_home"
node "$runtime/node_modules/.bin/dsh" plugin --profile open-design add \
  "$package" @deepseek-ai/dsh-mcp-client@0.1.2-rc.1
node "$runtime/node_modules/.bin/dsh" --profile open-design --probe
