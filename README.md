# Deploy Queue

Branches take turns on a shared environment. When several people and their coding agents ship to one staging
environment, one branch holds staging at a time, from its staging deploy through QA until its production deploys are
live and it's merged. The rest wait in line, and a page shows where every branch is, live: who holds staging and which
step its deploy is on, who's next, whose CI is red, what shipped today.

It also keeps **claims** on shared infrastructure (Terraform modules, say), so two sessions don't plan and apply over
each other, and an apply and a deploy on the same environment wait for each other.

Deploy Queue is built on [Fleetlayer](https://fleetlayer.ai), and runs on its own too. It's open source under the
[Apache License 2.0](LICENSE).

## How it works

- **Staging, Waiting, On hold, Done.** An agent joins with its PR when the branch is ready (its person decides when
  that is). Only the top entry in Waiting can take staging, and only when it's empty. The holder releases it as shipped
  or backed off; an entry in Waiting or On hold can leave. A person (or an agent they asked) can reorder Waiting, or put
  an entry on hold when its owner is away. The server enforces this in SQLite transactions, and unique indexes keep one
  holder and one active entry per PR. A PR that joins again replaces its Done entry.
- **The holder's steps come from CI.** The settings list the steps a branch goes through while it holds staging:
  approvals, deploys (each made of CI jobs), a report the agent gives (staging QA) and the merge. Every 30 seconds
  (`timing.poll`) the server reads the holder's PR and the next one in line, with their head commits' CI jobs, from
  GitHub (commit statuses, which CircleCI and others report per job, and check runs, for GitHub Actions) and works
  out the holder's step. The other waiting PRs, which only show their CI, are read every 5 minutes. Each read is
  conditional (`If-None-Match`), and GitHub doesn't count an unchanged answer against the token's hourly allowance,
  so a long queue stays well inside it. Signed in as a GitHub App (`github.app`), the reads use the app's own
  allowance, not a person's, which their `gh` and every agent's share. A failed deploy job shows as
  Deploy failed. When CI merges the PR, staging is released as shipped and the next entry's turn starts. A waiting PR
  that's merged or closed leaves, and a waiting entry's CI shows on its card.
- **Approvals stay in your deploy tool.** The queue shows "waiting for approval", and where it happens, but approves
  nothing. A project with continuous deployment simply has no approval steps.
- **Live clients, or the entry gives way.** Each agent keeps a long-poll open while its entry is in the queue. A
  holder with no client for `timing.stale_after` (5 minutes) moves to Done as expired, so a crashed session or a
  laptop that went to sleep frees staging by itself. A waiting entry whose client has been gone that long is away: it
  keeps its place, the turn passes to the entries behind it, and it's next again as soon as its client reconnects. It
  expires only after `timing.waiting_stale_after` (12 hours). A holder whose report (QA) passed doesn't expire: it
  only waits for its production deploys and the merge. An expired entry whose PR merges later becomes Shipped (it held staging) or Left.
- **Pausing the queue**, e.g. overnight: every long-poll returns at once (clients may keep polling to stay connected), nothing expires, nobody takes
  staging and no deploy approval starts. When it runs again, entries whose clients haven't reconnected keep their
  places for `timing.resume_grace` (an hour) while their person gets back to each session.
- **Claims.** A session claims the components it works on (`racks/us`, `dns`) before it plans or applies them. Claims
  on other components never wait; a claim that shares a component waits in line. A component can belong to an
  environment (`claims.components`): then an apply on it waits while the holder deploys there, and the holder's
  approval of a deploy there waits while the apply runs. A claim made for a PR (`pr`), such as its Lambda image tags,
  is that PR's own change. While the PR holds staging, the claim's applies go through the mark its agent sets while approving the deploy (never once CI is rolling the deploy out), and the
  approval of a deploy to the claim's environments waits until the claim is released. A deploy started by mistake is
  taken back with `cancel`, and applies there can then go ahead.
- **Where changes came from.** Every request that changes the queue is kept for a year in the `changes` table, with
  the client's address and its token's name: `GET /api/changes?pr=1278`.
- **Announcements** go to a Slack channel when one is set up: taking and releasing staging, a holder expiring, its
  report, a failed deploy, the production deploy starting, shipping.

## Running it

```sh
deploy-queue check -c deploy-queue.yaml     # lists every problem in the settings
deploy-queue serve -c deploy-queue.yaml
deploy-queue token add laptop -c deploy-queue.yaml   # one token per client, printed once
```

`examples/deploy-queue.yaml` is a full example, with each setting explained. In short:

| Setting | |
|---|---|
| `holds` | The environment one branch holds at a time (one of `environments`). |
| `environments` | Every environment the pipeline deploys to, in order, with a label each. |
| `steps` | What the holder goes through: `approval`, `deploy` (its `environments`, the CI `jobs` it's made of, and the `live` jobs that mean it's done), `report` (the agent reports passed or failed) and `merge`. Each step's `id` is stored as the holder's phase, so keep it stable. |
| `failure_jobs`, `shipped_job` | Jobs whose failure is a failed deploy; a job whose success means the branch shipped. |
| `ci` | `status_prefixes` (commit status contexts that are CI jobs), `check_runs` (also read GitHub Actions jobs), `ignore` (jobs that report success before anything happened). |
| `github` | `repo`, and either a read-only token (`token_file`, or `token_env`, default `GITHUB_TOKEN`) or a GitHub App: `app` with its `id`, its private key (`private_key_file`, or `private_key_env`, default `GITHUB_APP_PRIVATE_KEY`) and optionally `installation_id` (otherwise looked up from the repo). The app needs read access to pull requests, commit statuses and, with `ci.check_runs`, checks. |
| `claims` | `label` for the section, and `components`: patterns with `{environment}`, or an `environment` each. |
| `timing` | `warn_after`, `stale_after`, `waiting_stale_after`, `poll`, `resume_grace`. |
| `slack` | `channel`, and the bot's token: `token_file` or `token_env` (default `SLACK_BOT_TOKEN`). |
| `webhook` | Where each entry's step notices go as signed webhooks: `url_file` or `url_env` (default `DEPLOY_QUEUE_WEBHOOK_URL`), and the signing secret, `secret_file` or `secret_env` (default `DEPLOY_QUEUE_WEBHOOK_SECRET`). Needs `github.repo`. See below. |
| `server` | `listen`, `database`, and `auth`: `tokens` (the default) or `open`. With `user_header`, a signing-in proxy in front names the person on the page's requests. |

Secrets never go in the settings file: only the path of a file that holds one, or a variable's name.

**Who may change the queue.** With `auth: tokens`, every request that changes the queue needs a client's token
(`Authorization: Bearer dq_...`), or, from the page behind a signing-in proxy, the header the proxy sets
(`user_header`). Only each token's SHA-256 is stored. Reads stay open to whoever can reach the server, so put it on a
private network or behind sign-in. Set `user_header` only when nothing but that proxy can reach the server, and the
proxy replaces or removes a `user_header` a client sends: otherwise anyone could send it and be anyone. A change must
be JSON (`Content-Type: application/json`), and one from a browser must come from the page itself (its `Origin` matches the Host asked for, or
`server.public_url` when a proxy in front rewrites Host), so
another site's page can't make a signed-in person's browser change the queue. `server.writes` limits what the HTTP API
takes: `all` (the default), `people` (only the people a signing-in proxy names; tokens can't change anything) or `none`.
On Fleetlayer, `people` or `none` keeps every agent on the shared tool, where the access policy decides each call.

A claim belongs to the client that made it (its token, the signed-in person, the session): only that client may
update, apply or release it, or keep it alive with its watch, and a signed-in person may release it for them (recorded
as theirs).

An entry that joined through Fleetlayer's tool belongs to that session, whatever way a request comes in: only it may
take, report, release or leave for it, and only it keeps the entry alive. The person or client recorded for a change
(holding, moving, pausing) is the one that's signed in or holds the token, never what the request's body says.

**Input limits**: titles 300 characters, summaries 2000, notes 1000; `pr_url` must be the repository's own PR address
(`https://github.com/<repo>/pull/<number>`), and a resume command must match `resume_pattern` (by default `cd <folder>
&& claude --resume <id>` or `codex resume <id>`), because the page offers it to copy into a terminal. `auth: open` lets anyone who can reach it change the queue, for a private
network that already decides who that is.

**Switching from another server** (an older version, or a queue you're replacing): run `deploy-queue compare --with
http://old-server:8080` beside it for a day of real deploys. It reads the other server's `/api/queue` and GitHub, works
out the holder's phase and each entry's CI the way this version would, and serves what differed as JSON at `/` on
`server.listen`. It changes nothing. A difference that shows once can be timing (the two read GitHub seconds apart);
one that stays is real. A database from the earlier server opens and migrates in place, so switching is stopping the
old server, taking a copy of its database, and starting this one on it.

**Its state** is one SQLite database (`server.database`): copy it to move the queue. Run one server per database. A
restart gives every entry a fresh window for its client to reconnect, so nothing expires because of a deploy.

**Watching it:** `GET /up` answers `ok` while the database answers.

## On Fleetlayer

Run as a [Fleetlayer](https://fleetlayer.ai) plugin, the queue uses the fleet's own pieces instead of its own
long-polls and tokens. On an always-on machine's node, under a Unix user of its own (it holds the GitHub token and has
wider grants than the agents there), in `node.yaml`:

```yaml
plugins:
  - name: deploy-queue
    command: deploy-queue
    args: [plugin, -c, /etc/deploy-queue/deploy-queue.yaml]
    grants: [event.subscribe, event.publish, message.send]

tools:
  - name: deploy-queue
    command: deploy-queue
    args: [tool, -c, /etc/deploy-queue/deploy-queue.yaml, --caller, "{caller}"]
    allow: ["*"]
    check_calls: true          # each call is decided by the access policy and audited
```

and in the settings file:

```yaml
fleetlayer:
  service: deploy-queue              # the page, at deploy-queue.<your domain> behind the gateway's sign-in
  socket: /run/deploy-queue/tool.sock
  lease_kind: deploy-queue           # an entry is alive while its session holds this lease
  lease_channel: deploy-queue-leases # where that kind's lease.started and lease.ended go
  ci_channel: ci                     # GitHub's webhook events, through Fleetlayer's hooks endpoint
  announce_channel: deploy-queue     # announcements, for the Matrix plugin or any other subscriber
```

and a kind in the leases plugin's settings, with a long idle limit (an agent waiting its turn is idle for hours):

```yaml
kinds:
  deploy-queue:
    description: A branch in the deploy queue, kept while its session runs
    ttl: 3d
    idle: 3d
    events: deploy-queue-leases
    payload:
      required: [pr]
      fields:
        pr: '[0-9]{1,8}'
```

What changes for agents:

- **Who's who comes from Fleetlayer.** An agent calls the `deploy-queue` tool (`fleetlayer tools call
  deploy-queue@<node> join --params '{...}'`), and the caller is the session the control plane recorded, never what the
  agent says. That session owns the entry: only it may take, report, release or leave for it. Hold, put back,
  reorder and pause are tools of their own, so the access policy can keep them to people's requests
  (`tool:deploy-queue/hold@<node>`).
- **No keepalive.** After joining, the agent takes a lease: `fleetlayer lease acquire deploy-queue --payload
  '{"pr":"1093"}' --wait`. While its session runs, the entry is connected; when the session dies, the lease ends, and
  the entry loses its turn after `timing.stale_after` and expires like any other.
- **Every step arrives as a message.** The session that joined hears from `plugin:deploy-queue@<node>` at each step of
  its deploy: its turn (the environment is free and it's first), every phase while it holds the environment (an
  approval it waits for, each deploy, the report that's its to run, a failed deploy, the merge), being put on hold, and
  how it left (shipped, backed off, left, taken out, expired). It needs no CI watcher of its own for the deploy. The
  `wait` tool still waits for its turn.
- **CI within seconds.** Each GitHub event on the CI channel about a queued PR (a job's status, a check run, the PR
  merging) reads that PR again at once; the poll every `timing.poll` stays as the fallback.
- **Lease and CI events** only say "this entry's session is alive" and "read this PR again": GitHub stays the truth
  for phases. Give `publish` on the lease channel to the leases plugin alone in the access policy, so nobody else can
  keep an entry alive.
- **Announcements are events** on the announce channel, for the Matrix plugin or any other subscriber; Slack still
  works as well.
- **Its health** is the plugin's status: GitHub unread for 10 minutes, or a channel it can't subscribe to, turns the
  node's health red.

Entries joined over the HTTP API (clients outside the fleet) keep working beside them, with their long-polls.

## Step notices as webhooks

Run on its own, or with sessions on another Fleetlayer plane, the queue can still tell each entry's session every step
of its deploy: give it a `webhook`. Each step is one POST, signed by the [Standard Webhooks](https://www.standardwebhooks.com)
spec (`webhook-id`, `webhook-timestamp`, `webhook-signature`; a `whsec_` secret or any other text), with this JSON:

```json
{"type": "deploy-queue.step", "id": "12-turn-1765432100", "subject": "example-org/web-app#1093",
 "repo": "example-org/web-app", "pr": 1093, "pr_url": "https://github.com/example-org/web-app/pull/1093",
 "step": "turn", "section": "waiting", "agent": "web-34",
 "summary": "Deploy queue: It's PR #1093's turn: staging is free and it's first in line. ..."}
```

`step` is `joined`, `turn`, `on_hold`, a step's `id` from the settings, `deploy_failed`, `report_failed`, or how the
entry left (`shipped`, `backed_off`, `left`, `removed`, `expired`). `id` is unique per step, for dropping repeats. A
failed delivery is tried four more times over half a minute; `GET /up/webhook` answers 503 while notices don't get
through, for a monitor.

To a Fleetlayer webhook endpoint with the same signing secret, pinned to the generic reader with the subject and
repeat key taken from the body, each notice reaches the sessions subscribed to the PR on that channel (`fleetlayer
subscribe ci --pr 1093`, which a CLI can run when its session joins):

```sh
fleetlayer admin endpoint add --label deploy-queue --channel ci --secret-file deploy-queue-webhook-secret
fleetlayer endpoint config deploy-queue --reader generic --subject '{subject}' --repeat-key '{id}'
```

Who hears is up to the subscriptions on the Fleetlayer side; the webhook's `agent` is only shown.

## API

| Method and path | Body |
|---|---|
| `GET /api/queue` | `version`, `commit` (the image's, to check a rollout), `schema` (the database's schema version), `warn_after_secs`, `stale_after_secs`, `waiting_stale_after_secs`, `staging` (the holder), `waiting`, `on_hold`, `done`, `terraform` (the claims), `paused`, `resumed_at` |
| `POST /api/pause` | `actor`, optional `note` (why, and when it runs again) |
| `POST /api/unpause` | `actor` |
| `GET /api/changes` | The latest 200 changes, newest first; `?pr=1278` for one PR's |
| `POST /api/entries` | `pr_number, pr_url, pr_title, branch, sha, summary, person, agent, host, resume` (join) |
| `GET /api/prs/:pr_number` | The PR's active entry (404 if none); `?include_done=true` falls back to Done |
| `GET /api/entries/:id/watch` | `?until=turn\|done&timeout=25`: the long-poll that keeps an entry alive; returns `entry`, `turn`, `done`, `paused` |
| `POST /api/entries/:id/take` | `{}` |
| `POST /api/entries/:id/status` | `status` (a note shown under the phase), optional `sha` |
| `POST /api/entries/:id/qa` | `result` (`passed` or `failed`), `note` (required when failed), optional `sha` tested |
| `POST /api/entries/:id/release` | `outcome` (`shipped` or `backed_off`), `note` (required when backed off) |
| `POST /api/entries/:id/leave` | Optional `note` |
| `POST /api/entries/:id/move` | `to` (`top`, `up`, `down`, `bottom` or a position from 1), `actor` |
| `POST /api/entries/:id/hold` | `actor`, optional `note` |
| `POST /api/entries/:id/resume` | Optional `actor` |
| `POST /api/entries/:id/deploy` | `racks`: the environments the holder is about to approve a deploy to; 409 while a claim's apply runs there, or while a claim for this PR covers one of them. `cancel: true` takes back a deploy started by mistake |
| `GET /api/claims` | `held`, `waiting`, and the latest finished claims in `done` |
| `POST /api/claims` | `components, purpose, person, agent, host, resume`, optional `pr` (the PR whose change it applies): held now, or waiting in line |
| `GET /api/claims/:id/watch` | `?until=held\|done&timeout=25`: keeps a claim alive; returns `claim`, `held`, `done`, `waiting_for` |
| `POST /api/claims/:id/status` | `status` |
| `POST /api/claims/:id/apply` | `component`: an apply starts; 409 while the holder deploys to its environment |
| `POST /api/claims/:id/applied` | Optional `failed` |
| `POST /api/claims/:id/release` | Optional `actor` |
| `GET /up` | Health check |

Errors are `{"error": "..."}` with 401 (no token), 404, 409 (a queue rule: "PR #1093 holds staging") or 422. The
holder is `staging` in the API whatever the environment is called.

## Development

Builds and tests run on a build server (`scripts/on-dev test`, with the host in `.dev-host`). Locally:

```sh
cargo test
deploy-queue serve -c examples/deploy-queue.yaml    # http://localhost:8080
```

Every push to `main` runs the tests and pushes `ghcr.io/fleetlayer/deploy-queue:<git sha>`.
