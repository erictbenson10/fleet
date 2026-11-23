# CI repair and event delivery

CI repair remains inside the existing bugfix/feature workflows. Fleet reads the
current owned PR head and gathers commit contexts, Actions run/job identifiers,
failed-job log excerpts and outstanding jobs. A failed assertion can queue one
repair on the existing branch after outstanding checks finish. Unknown failures
remain visible rather than silently spending the product attempt budget.
Infrastructure failures rerun CI under a separate bounded budget. Missing or
pending CI has a durable deadline (`ci_wait_timeout_s`, default 3600 seconds).

The native Gitea **status** event is supported by the deployed 1.26.4 server.
Its Actions job updater calls the commit-status service, which emits a webhook
containing repository, SHA, context and state. This is established in the tagged
[Actions implementation](https://github.com/go-gitea/gitea/blob/v1.26.4/services/actions/commit_status.go)
and [webhook notifier](https://github.com/go-gitea/gitea/blob/v1.26.4/services/webhook/notifier.go).
Do not rely on `workflow_run` for this integration.

`POST /webhooks/gitea/ci` checks `X-Gitea-Signature` against an HMAC-SHA256 of the
raw request body using `FLEET_CI_WEBHOOK_SECRET` (the environment variable name is
configurable). Signed events from unmanaged repositories are rejected. A valid
request returns 202 with `queued: true` immediately and coalesces a background CI
scan. Events arriving during a scan guarantee a follow-up pass. Payload success
or failure is never trusted: the controller rereads live owned PR state. Periodic
reconciliation remains recovery for missing deliveries and server restarts.

## Install a dedicated Fleet hook

Existing Corner hook 22 and Fleet hook 33 send status events to the older
10.0.2.11:8080 dispatcher. Keep them intact. The provisioner below only creates
or updates a hook whose destination exactly matches the supplied Fleet URL.
It retains other hooks and their events, and never prints tokens or secrets.

First inspect on the Fleet node:

```sh
uv run python -m fleet.ci_hooks --action inspect \
  --fleet-url http://10.0.3.40:8300
```

After the new handler is deployed, prepare its private shared secret:

```sh
uv run python -m fleet.ci_hooks --action prepare-secret
```

This appends a stable random secret to `/opt/fleet/.env` with mode 0600. It keeps
existing variables. Restart Fleet through its normal deployment procedure so the
new handler loads the secret, then install the native status hooks:

```sh
uv run python -m fleet.ci_hooks --action install \
  --fleet-url http://10.0.3.40:8300
```

The default config and environment paths can be overridden with `--config` and
`--env-file`. Repeated installation updates the same dedicated hook. Multiple
hooks already targeting that exact endpoint cause a visible error, rather than
silently removing one. Installation does not resume paused workers or adopt
unrelated PRs. Verify an actual subsequent Gitea delivery and resulting current
head CI event before claiming event delivery is live.

## Continuation and evidence

`ci.status` and `ci.logs(job_id)` expose scoped diagnostics; logs must belong to
the caller's repository and current workspace SHA. Retries carry the previous
CI snapshot into their context and preserve policy/resource limits. A snapshot
from an older head is labelled historical and must be refreshed before planning.

Evidence records include test command, head/base/tree and environment identity,
result and an artifact retained under the node's `logs/evidence` directory.
Tests run before commit can be bound to the committed head only when the tested
files, base and environment are identical. Changed inputs invalidate evidence;
newer failed evidence revokes older success. Strictly matching evidence can be
reused by a verification-only retry without a dummy commit. Existing unbound
legacy evidence is never imported across attempts.

Fleet can reconcile an owned externally merged PR without pretending it reviewed
or landed it. The current run becomes complete and the external merge is
recorded; failed historical attempts remain available for inspection.

## Interrupted reviewers

Reviewers participate in Fleet's shutdown tracking, including while their
workspace or container is being prepared. Their lease is renewed throughout
setup and execution. An expired review lease retries the same review attempt;
it does not put the PR back into the implementation queue.

A daemon shutdown or failed critic records `review.interrupted` and leaves the
attempt in `review` for reconciliation to retry. Partial output from that call
cannot approve or reject the PR. Repeated failures outside shutdown are bounded
by `review_routing.call_wall_s` and eventually park with the failure class in
the verdict event. A completed critic that actually omits its verdict still
parks as advisory. CI, evidence, independent-review and merge checks remain in
effect on every retry.

Review context refreshes verification immediately before starting the critic.
A successful check supersedes earlier gap snapshots, including gaps resolved
when push bound the evidence to the final commit. Historical hold comments do
not override that current result; the merge stage still verifies the evidence.
Sandboxed reviewers receive read-only mounts of their run's retained evidence
directories at the paths named in context. Other runs and the parent artifact
store are not mounted, and symlinked attempt directories are excluded.
