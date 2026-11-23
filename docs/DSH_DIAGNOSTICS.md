# dsh readiness and session telemetry

Run `fleet dsh-doctor --config /opt/fleet/config.yaml` on a Fleet node to check
the configured dsh binary, Node, template profile and installed MCP package.
To inspect an actual generated worker configuration, add
`--home /var/lib/fleet/work/<attempt>.dsh`. `--profile tui` inspects an interactive
profile. The command reads local files and runs `node --version`; it does not
start a model, connect to a collector, or require the Fleet database.

The JSON result distinguishes template readiness from the effective pod's
provider, default model, reasoning effort and MCP connection. It reports failed
checks and returns a nonzero exit status when readiness is incomplete. Raw
settings, model API keys, MCP bearer tokens and exporter headers are omitted.

Installed telemetry is not enabled telemetry. The native
`@deepseek-ai/dsh-session-telemetry-otel` plugin defaults to `DISABLED` and exports
**OTLP logs**, not trace spans. Fleet's optional configuration uses that plugin's
actual `mode`, `exporter.url` and shutdown timeout fields:

```yaml
harness:
  dsh:
    telemetry:
      mode: FULL
      endpoint: http://collector.internal:4318/v1/logs
      shutdown_timeout_ms: 3000
```

This is an example; it does not provision a collector. Configure an appropriate
collector reachable from the worker container and install the plugin in the profile
before enabling export. Allow its resolved destination and port under
`sandbox.egress.allow` when using a private collector; container loopback refers
to the pod itself. Supported
modes are `DISABLED`, `FULL` and `FEEDBACK_ONLY`. Export stays disabled by default.
Fleet writes an idempotent `sessionTelemetry-otel` insertion into each generated
profile's `cordis.patch.yml`, alongside its MCP connection. Returning the mode to
`DISABLED` removes Fleet's exporter insertion. Template-authored exporters should
also be disabled in the template when turning telemetry off.

The doctor shows the effective native telemetry mode and exporter destination
without URL credentials or query strings. A ready configuration does not prove
collector delivery. Confirm delivery with a bounded worker run and the collector's
received log records before claiming export is operational.

Readiness is also not evidence that dsh improves completion or reduces cost. Use
matched tasks with the same model, gates and resource limits to compare harnesses;
retain outcomes, elapsed time, tokens, tool failures and intervention counts.
Fleet's existing local token usage ledger remains distinct from provider billing
and from optional session log export.
