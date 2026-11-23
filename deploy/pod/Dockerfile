# The wrapper verifies the toolchain content ID before building.
ARG TOOLCHAIN_IMAGE=fleet-pod:5
FROM ${TOOLCHAIN_IMAGE} AS build
USER root
RUN mkdir -p /tmp/dsh-source /tmp/pnpm-reviewed /tmp/compat-results \
    && chown agent:agent /tmp/dsh-source /tmp/pnpm-reviewed /tmp/compat-results
COPY source /tmp/policy
COPY inputs /tmp/inputs
USER agent
WORKDIR /tmp/dsh-source
ENV CI=1 DSH_TELEMETRY_DISABLED=1 NODE_OPTIONS=--max-old-space-size=4096
RUN python3 /tmp/policy/unpack.py \
    && python3 /tmp/policy/prepare.py /tmp/dsh-source /tmp/policy \
    && cp /tmp/policy/pnpm-lock.yaml pnpm-lock.yaml
# Only acquisition has a network. No lifecycle/postinstall scripts.
RUN node /tmp/pnpm-reviewed/bin/pnpm.cjs install --frozen-lockfile --ignore-scripts
RUN --network=none bash /tmp/policy/compile.sh

FROM ${TOOLCHAIN_IMAGE}
USER root
ARG SOURCE_COMMIT=183f08e9c6dde7e36cd2318eaee70b0da08fb35e
LABEL org.opencontainers.image.source="https://git.example.internal/cornerstone/deepseek-harness" \
      org.opencontainers.image.revision="${SOURCE_COMMIT}" \
      org.opencontainers.image.version="0.1.5-rc.1-fleet.2"
COPY --from=build /tmp/dsh-runtime /opt/fleet/dsh-releases/${SOURCE_COMMIT}
COPY --from=build /tmp/compat-results/summary.json /usr/share/fleet/dsh-compat.json
COPY source/lock.json /usr/share/fleet/dsh-source-lock.json
RUN rm -rf /opt/fleet/dsh \
    && ln -s /opt/fleet/dsh-releases/${SOURCE_COMMIT} /opt/fleet/dsh \
    && chmod a+rx /opt/fleet/dsh/source/apps/cli/lib/bin.js \
    && chown -R root:root /opt/fleet/dsh-releases \
    && chmod -R go-w /opt/fleet/dsh-releases
ENV DSH_TELEMETRY_DISABLED=1
USER agent
WORKDIR /var/lib/agent
CMD ["sleep", "infinity"]
