---
name: deploy-queue
description: Take your turn on a shared staging environment through Deploy Queue on a Fleetlayer fleet, with the deploy-queue shared tool and a lease that keeps your place. Use when your person says a branch is ready for staging, when a message says it's your PR's turn, when you're about to approve a deploy, when you report staging QA, or when your person asks you to hold, reorder or pause the queue.
---

# Deploy Queue

One branch holds the shared environment (staging) at a time; the rest wait in line. You reach the queue through the
`deploy-queue` tool a node shares (`fleetlayer tools list` names it, say `deploy-queue@server`). Fleetlayer tells the
queue which session you are, so the entry you join is yours: only you can take, report, release or leave for it.

The project's own instructions (its `AGENTS.md`, or a deploy doc it names) say when a branch is ready, what QA covers
and who approves production. They come first.

## Join, only on your person's yes

```sh
q=deploy-queue@server     # the node that shares it
fleetlayer tools call $q join --params '{"pr_number": 1093, "pr_url": "https://github.com/org/app/pull/1093",
  "pr_title": "…", "branch": "…", "sha": "<full head commit>", "summary": "What it does. QA: what it covers.",
  "resume": "<the command that resumes this session>"}'
fleetlayer lease acquire deploy-queue --reason "PR 1093 in the deploy queue" --payload '{"pr":"1093"}' --wait
```

The lease keeps your entry alive while your session runs: don't release it until the PR leaves the queue. If your
session ends, the lease ends with it, and the entry expires a few minutes later, so staging never waits for a session
that's gone.

## Your turn

When staging is free and you're first, you get a message from `plugin:deploy-queue@<node>`. After that, every step
of your deploy comes the same way (waiting for an approval, deploying, live on staging and your QA to run, a failed
deploy, merging, shipped), so you don't need a CI watcher for the deploy. You can also wait for your turn:
`fleetlayer tools call $q wait pr=1093 --timeout 3600`. Then rebase, wait for green CI, and:

```sh
fleetlayer tools call $q take pr=1093
fleetlayer tools call $q deploy --params '{"pr": 1093, "racks": ["staging"]}'   # right before each approval
```

`deploy` waits for nothing itself: it's refused while a claim's apply runs on that environment, so try again when it
finishes, and never leave the line because of it.

## While you hold it

```sh
fleetlayer tools call $q status pr=1093 status="rebasing"                # a note under your phase
fleetlayer tools call $q qa pr=1093 result=passed                        # or result=failed note="what failed"
fleetlayer tools call $q release pr=1093 outcome=backed_off note="why"   # give it back without shipping
fleetlayer tools call $q leave pr=1093 note="CI failed"                  # not ready after all (from the line)
```

The page follows your deploy through CI by itself. When CI merges the PR, the queue releases staging as shipped; then
release your lease (`fleetlayer lease release <id>`).

## Other people's entries

`hold`, `resume`, `move` and `pause` are for when your person asks: never move your own entry ahead, put someone
else's on hold, or take back an entry a person put on hold, on your own. An entry on hold is a person's decision:
tell your person once and wait for them.

`fleetlayer tools call $q queue` shows the whole queue.
