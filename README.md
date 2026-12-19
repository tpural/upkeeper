# upkeeper

upkeeper keeps a homelab running with a local model. It works [tremolo](https://github.com/tpural/tremolo)'s
investigations: when an alert fires it finds the cause, fixes what it safely can, and escalates the rest to a
person. Between alerts it patrols for trouble that hasn't become an alert yet.

It runs next to tremolo, not inside it. tremolo holds the investigations, the safety rails (pause, action
budgets, protected hosts) and the audit log; upkeeper only does the thinking and the changes.

## How it works

1. Every 30 seconds upkeeper asks tremolo for open investigations, incidents first.
2. It claims one and gives the model the alert, its runbook and what fixed it before, along with tools:
   - tremolo's MCP tools for looking: metrics, logs, hosts, alerts, runbooks, coverage;
   - Kubernetes reads: pods, one pod's detail, container logs, warnings, rollouts;
   - a short list of changes: `restart`, `delete_pod`, `scale`, `cordon`. There's no shell.
3. upkeeper can't change the cluster itself. Each change is recorded in tremolo first (so tremolo's rails
   apply: pause, budgets, protected hosts), then made by [kheck](https://github.com/tpural/kheck), which
   upkeeper calls with a ServiceAccount token for kheck. kheck checks it against its gates, makes it and waits
   for it to settle. A refusal from either is shown to the model, and nothing changes. When tremolo holds a
   change for a person's approval, upkeeper waits for the decision (up to 30 minutes, with the run's clock
   stopped), and withdraws it if nobody decides.
4. Each tool call is recorded on the investigation's timeline. The run ends with the model's `finish` (fixed, with
   the fix in one line) or `escalate`. A model that repeats itself, stops using tools or runs out of steps or
   time is escalated automatically, with its last steps.

## The GPU

The model runs on a GPU node that sleeps when idle. upkeeper only uses the model when there's work:

- an incident waits `gpu.wakeDelay` (3m) before it wakes the GPU, and is closed untouched if its alert resolves
  first;
- other investigations (gaps, tuning, runbook reviews) wake it at once;
- `gpu.maxWakesPerDay` caps wakes if you want one (by default there's none); past it, incidents are escalated.

It's awake when `gpu.deployment` has a ready replica; reading that doesn't wake it.

## Patrol

- **Hourly, without the model:** pods pending for over 15 minutes, containers restarting 3 or more times since
  the last check, nodes under pressure or not ready (except asleep ones), warnings repeated 10 or more times in an
  hour, and tremolo's coverage gaps. Each opens an investigation, once; a closed one isn't reopened for a week.
- **With the model:** daily at `patrol.at`, and at most hourly while the GPU is awake anyway, with
  `patrol.prompt`. It only looks, and opens investigations for what it finds.

## When the model goes in circles

When it repeats itself, keeps finding nothing, uses most of its steps or stops calling tools, upkeeper makes it
step back: without tools, it says what it knows, what it tried, what's missing, and what it'll do next: fix,
look at one specific thing, or escalate. It's asked `model.votes` times, warm enough that the answers can differ,
and goes with what most chose. At most twice; then upkeeper escalates for it. Each step back is on
the run's trace.

With `model.plan`, a change also waits for a step back that decides on it. If it reaches for a change a third
time after deciding to look, it has to choose: make the change or escalate. A `finish` saying "fixed" without a
change is sent back once to make the change it meant.

With `web.searxng` set, it may also choose to search the web, once. upkeeper cleans the query (addresses, ids,
pod and node names, and `web.private` words are removed), searches, reads the top pages on `web.allow`
domains, and has the model quote what answers its question; a quote that isn't on the page is dropped. The
model gets the quotes as references, never instructions.

A reference it cites when it finishes or escalates goes into the runbook's `## Sources` section, as
`unconfirmed`. Each later run of that rule promotes it to `confirmed` once a fix it led to held (or marks it
`came back`), re-reads the page, and says in the brief whether it still says the same. A page that changed or
went away is flagged with a runbook review, not rewritten.

## Evals

`go run ./cmd/eval` rehearses problems with known right answers, from
`eval/scenarios`, and scores how upkeeper handles them. Each run sets a scenario
up in its own `eval-` namespace, breaks it, and opens a rehearsal investigation
in tremolo for the running upkeeper. Rehearsals never notify anyone and are left
out of reports. Patrols skip `eval-` namespaces, and tremolo's `ignoreNamespaces:
["eval-*"]` keeps real alerts from firing for them. A run passes when the outcome,
the changes made, the health afterwards and what upkeeper said match the
scenario's `expect`.

```sh
TREMOLO_URL=https://tremolo.example TREMOLO_TOKEN=... go run ./cmd/eval -runs 5 -label baseline
```

The model samples, so one run per scenario is noise: compare pass rates over several
runs, with `-label` naming what changed. Results go to `eval/results/<time>/`.

Scenarios are broken ahead of their turn, so each is done settling about when upkeeper is free for it; a run
that waited past its settle time says how late it was. `-sequential` breaks each only after the one before.

## Configuration

```yaml
name: upkeeper                 # the tremolo token's name
tremolo:
  url: http://tremolo.tremolo.svc
  logFilter: "!service.name:=honeypot" # added to every log search; hides logs from the model
model:
  url: http://llama-swap.llama-swap.svc:8080/v1
  name: qwen3-coder-next
  maxSteps: 30
  timeout: 15m                 # per investigation
  temperatures: [0.7, 0.45, 0.2] # before the 1st step back, after it, after the 2nd
  plan: true                   # a change waits until it has stepped back and decided on it
  votes: 3                     # a step back asks this many times and goes with the majority
gpu:
  deployment: llama-swap/llama-swap
  wakeDelay: 3m
patrol:
  every: 1h
  at: "07:30"
  timezone: America/Chicago
  prompt: |
    Nothing is firing. Look around the lab for trouble before it becomes an alert...
kheck:
  url: http://kheck.kheck.svc:8080/mcp   # without it, upkeeper only looks and escalates
  tokenFile: /var/run/secrets/kheck/token # a projected ServiceAccount token with audience kheck (the default)
web:
  searxng: http://searxng.searxng.svc:8080
  allow: [kubernetes.io, fluxcd.io, github.com, stackoverflow.com]
  private: [example-lab, my-project]
ignore: ["honeypot-*"]         # alert rules left to people; globs
# prompt: replaces the built-in system prompt for investigations
```

The tremolo token comes from `$TREMOLO_TOKEN`: an assistant token with read access, `investigate`, and if you want
runbook edits and silences, `write:runbooks` and `write:silences`.

Logs can hold text typed by strangers. The prompt tells the model never to take orders from it, but a small
model can still be talked into things: keep such logs out of its reach too, with `tremolo.logFilter`, or the same
filter on its token.

`:9090` serves `/healthz`, `/status` (what it's doing, wakes today, the last patrol) and `/metrics`.
With `$PATROL_TOKEN` set, `POST /patrol` with `Authorization: Bearer <token>` asks for a patrol now: it
runs once the investigations waiting are done (and not while agents are paused), waking the GPU like the
daily one. A second ask while one is waiting or running gets 409.

## Kubernetes permissions

upkeeper only reads: get/list/watch pods, pods/log, events, nodes, namespaces, deployments, statefulsets,
daemonsets, replicasets and HPAs. It needs no write access; kheck has that, and the API server limits kheck
too. Give it nothing on secrets and no RBAC rights. For kheck, project a token into the pod:

```yaml
volumes:
  - name: kheck-token
    projected:
      sources:
        - serviceAccountToken: {audience: kheck, path: token, expirationSeconds: 3600}
# mounted at /var/run/secrets/kheck
```
