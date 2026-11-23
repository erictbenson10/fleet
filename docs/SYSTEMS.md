# Fleet systems and workflows

This is the runtime architecture of `cornerstone/fleet`. Solid arrows describe
implemented paths; the deployment snapshot in the integration report records
which services and schedules were actually enabled. Installing a workflow does
not enable its trigger or provision its credentials.

```mermaid
flowchart TB
    Operator[Operator: fleet CLI / TUI / HTTP API]
    Gitea[Gitea: issues, branches, PRs, reviews and Actions]
    Clock[Configured schedules and originators]
    Corner[Corner: document ingestion and artifact consumer]
    Secretary[Secretary: recording discovery and durable outbox]
    subgraph Fleet[Fleet control plane — CT 100]
        API[Authenticated API and queue]
        Loop[Reconcile: routes, pauses, admission, retries]
        DB[(Postgres 16: runs, leases, evidence, messages, budgets)]
        Crew[Durable crew tasks and handoffs]
        Guard[Sentinel and scoped MCP tools]
        Extract[Document runner and artifact validation]
        Meeting[Checkpointed meeting worker]
        Review[Independent review and merge gates]
    end
    Pods[Docker attempt workspaces: code, tests and browser]
    Local[Local model services: vLLM deployments]
    Paid[Optional paid reviewer: host credential, sandboxed commands]
    NC[Nextcloud: recordings, transcripts, minutes and Talk]
    STT[Speech-to-text and minutes model endpoint]
    Obs[Optional Loki telemetry and ntfy notifications]
    Deploy[CI deployment supervisor: drain, update, smoke, rollback, release]
    Legacy[Legacy agent-dispatch — CT 101 / Corner scripts/agentctl]
    Operator --> API
    Clock --> Gitea
    Gitea --> Loop
    API --> Loop
    Loop <--> DB
    Loop --> Crew
    Crew --> Guard
    Loop --> Guard
    Guard --> Pods
    Pods --> Local
    Pods <--> Guard
    Guard --> Gitea
    Loop --> Review
    Review --> Local
    Review --> Paid
    Review --> Gitea
    Gitea --> Deploy
    Deploy --> Fleet
    Corner --> API
    Loop --> Extract
    Extract --> Local
    Extract --> DB
    Extract --> Corner
    Secretary --> API
    API --> Meeting
    Meeting <--> DB
    Meeting <--> NC
    Meeting --> STT
    Meeting --> Gitea
    Loop <--> Obs
    Meeting --> Obs
    Operator -. separate service .-> Legacy
```

Fleet runs on `10.0.3.40:8300` in CT 100. Operator access normally uses
Tailscale SSH to `hypervisor-host` and `pct exec`; the public web application is Corner,
not Fleet. The example configuration names local vLLM instances at
`10.0.3.31:8001` and `10.0.3.32:8002`, the hypervisor's Gitea relay at
`10.0.1.10:3080`, and a separately provisioned Loki relay at
`10.0.1.10:3101`. These addresses describe configuration, not a health check.
CODS jobs retain repository queue priority when capacity is available. Both GPUs
are available to Fleet; CODS voice, chat, and training do not reserve either GPU
or take hardware priority over Fleet workloads.

Worker MCP tools enforce the attempt's policy, workspace fences, evidence
provenance and current pause state. Credentials for production systems stay
with the host-side clients. Paid reviewers use restricted native tools and a
separate command sandbox. A merge needs evidence for the reviewed head, green
required CI, a current base and no conflicting active claim. Updating a PR's
head requires new CI and review; a failing base withholds other merges.

## Workflow catalog

| Workflow | Entry and output |
| --- | --- |
| `bugfix` | Trigger-labelled issue → acceptance plan, regression evidence, PR, CI, independent review, merge and smoke |
| `feature` | Feature-labelled issue → implementation, evidence, PR, CI and independent review |
| `supervised-bugfix` | Explicit submission; runs the bugfix process and leaves approved work for the operator |
| `supervised-feature` | Explicit submission; runs the feature process and leaves approved work for the operator |
| `full-stack` | Explicit crew submission; durable task dependencies, branch handoffs, acceptance and integration |
| `plan-extract` | Subject submission by Corner; render pages, extract facts, validate artifact, return it to Corner |
| `meeting` | Secretary submission; transcription, minutes, Nextcloud publication, follow-ups and notification |
| `recap` | Configured automation; ledger and telemetry brief published as a report |
| `triage` | Configured automation; inspect and route issues with a report |
| `uitest` | Configured automation; browser journeys, screenshots and issue findings |
| `release` | Configured automation; native HTTP/UI/telemetry validation and explicitly armed recovery actions |
| `consolidate` | Configured automation; duplicate-code proposals and implementation with unchanged tests |

`ci_failure`, `logsweep` and `mention` originate work into other workflows;
they are not additional workflow executors. Schedules and enable/disable
settings are operator configuration. Credit accounting is available, while
resource enforcement defaults off pending a pilot. Release UI validation needs
a separate awaited audit handoff; until configured, it parks visibly. Selecting
`uitest_queue: false` explicitly requests HTTP/telemetry-only validation.

Learning consolidation, recursive planners, and the broader independent visual
and code-health audit designs under `docs/design/` are proposals. Their documents
do not mean those engines or schedules are deployed.

## Repository boundaries

- `cornerstone/fleet` owns the queue, runtime, tools, workflows and deployment.
- `cornerstone/corner` owns the application, document producers/consumers and
  its own CI/deployment. It also retains the legacy `scripts/agentctl` client.
- Secretary owns recording discovery and its durable submission outbox. Fleet
  owns meeting stages after acknowledgment; see [meetings](MEETINGS.md).
- Model services, Gitea, Nextcloud, Loki and infrastructure relays are separate
  services. Fleet configuration references them; Fleet does not silently create
  accounts, enable schedules or take GPUs from running CODS work.

Use `fleet status`, `fleet watch`, `fleet graph --once`, `fleet workflows`,
`fleet automations` and `fleet meetings` to inspect the appropriate surface.
See [the runbook](RUNBOOK.md), [crews](crews.md) and
[the Fleet algorithm](FLEET_ALGORITHM.md) for operational detail.
