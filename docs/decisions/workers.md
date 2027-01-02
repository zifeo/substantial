# Workers

A worker serves the workflows it is given: it scans their queues, leases runs, replays them and runs their steps (I-18). What it scans and claims, and when, is the core's agent ([lifecycle](core/lifecycle.md)); the host owns its settings, its signals and grace, its health, and the values every worker of a namespace must agree on.

## Presets

Implicit defaults were rejected: a preset names every value, `script` for a process that runs and exits, `service` for a long-lived one (I-18: "a preset is a named set of every setting, the only defaults there are"). The value each preset gives each setting, and what each costs or buys, are in the reference (I-18) and in [Architecture](../architecture.md#settings-that-drive-cost): `max_idle` trades listings for the latency of work from another process, `claim_ttl` renewals for takeover time, `continue_as_new_after` continuations for history reads.

**§ <a id="yxy5pzfkp">yxy5pzfkp</a> ~~A worker takes every setting from a named preset, `script` or `service`, and only its seven public settings may override it: `concurrency`, `max_idle`, `shutdown_grace`, `claim_ttl`, `continue_as_new_after`, `step_timeout` and `retention`.~~**

- (a) ~~A worker without a preset, an unknown setting, or a value of the wrong type raises `ConfigError` naming it.~~

- (b) ~~Every other value is the same in both presets, and no worker can change it.~~

Struck for [yqsf3z1qs](#yqsf3z1qs): `linger` and `lingering` join the public settings.

**§ <a id="yqsf3z1qs">yqsf3z1qs</a> A worker takes every setting from a named preset, `script` or `service`, and only its nine public settings may override it: `concurrency`, `max_idle`, `shutdown_grace`, `claim_ttl`, `continue_as_new_after`, `step_timeout`, `retention`, `linger` and `lingering`.**

- (a) A worker without a preset, an unknown setting, or a value of the wrong type raises `ConfigError` naming it.

- (b) Every other value is the same in both presets, and no worker can change it.

"The presets fix every other value, the same in both, and no worker can change them" (I-18). A value is a clause here only with the reason beside it; the others are in the reference's table.

**§ <a id="ry26kkc7v">ry26kkc7v</a> Every worker of every host gives the core the same fixed values:**

| (a) | `commit_every` | 0 s: each step is committed as it returns |
| (b) | `claim_skew` | 5 s, added to a lease's expiry for the clocks of two workers |
| (c) | `dedup_window` | 7 days |
| (d) | ~~`tombstone`~~ | ~~7 days~~ |
| (e) | `due_page` | 1,000 entries, an S3 page, and never more |
| (f) | `max_history_bytes` | 128 MiB of a run's history |
| (g) | `max_history_events` | 100,000 events of a run's history |
| (h) | `max_replay_inbox` | 10,000 messages consumed in one replay |
| (i) | `max_seen` | 100,000 message ids a continuation carries |
| (j) | `history_warn_percent` | 80, the share of a limit past which a commit warns |

`commit_every` 0 is what makes a crash lose only the steps running at that moment (I-1). The 7 days of `dedup_window` are how long a consumed message id is remembered: a sender that retries within them delivers once, and a workflow's send redone after a crash delivers once while workers serve due entries within them ([b7g8bsqaq](core/messages.md#b7g8bsqaq)). The id of a run is refused for as long as the run is kept, its retention, so no setting of its own bounds it. The history limits bound what one replay reads and holds, so one run that grows without end fails alone instead of exhausting its worker ([vkpvtd54g](values.md#vkpvtd54g)): 128 MiB and 100,000 events are far past what a loop keeps before it continues, 1,000 segments or 8 MiB, and 10,000 messages a replay and 100,000 carried ids far past an actor's inbox, so only a run that never compresses meets them, and the warning at 80 % leaves time to fix it.

A blocked run waits for a deploy, so trying it often buys nothing: a script, which runs and exits, tries it again soon, and a service, which waits for the next deploy, rarely.

**§ <a id="ksmvx2mfk">ksmvx2mfk</a> A blocked run is tried again after a backoff that starts at 1 s in `script` and 10 s in `service` and doubles at each block in a row, up to 1 min in `script` and 10 min in `service`.**

The store removes an ended run by the expiry its end writes, in whole days, as S3 lifecycle rules count them, so a retention is whole days, from the least expiry a store keeps to the most every store takes ([r4rsq6spn.c](store.md#r4rsq6spn)). Each retention in use on S3 needs its lifecycle rule ([cfdckf61n](adapters.md#cfdckf61n)), so a handful of values serve best.

**§ <a id="pnctq6tx8">pnctq6tx8</a> A `retention`, a worker's or a workflow's, is a whole number of days from 1 to 36,500, and any other raises `ConfigError`.**

- (a) ~~A workflow's `retention` overrides the worker's, and versions of one name that give one worker different retentions raise `ConfigError`.~~

A run that lingers keeps its worker's lease between its wakeups ([nq3jsk76s](core/lifecycle/leases.md#nq3jsk76s)): a wakeup that reaches another worker waits for that lease, so linger pays only where a deployment routes each chain's wakeups to one process. Both presets give `linger` 0 s, today's behaviour, and a `lingering` of 1,000 runs (I-18).

- (b) A workflow's `retention` takes precedence over its worker's.

**§ <a id="q6qn4p3r6">q6qn4p3r6</a> A `linger`, a worker's or a workflow's, is a duration of 0 or more, and `lingering` a whole number of runs of 0 or more; anything else raises `ConfigError`.**

- (a) ~~A workflow's `linger` overrides the worker's, and versions of one name that give one worker different lingers raise `ConfigError`.~~

- (b) A worker given a workflow whose `linger` is positive and a `lingering` of 0 raises `ConfigError`.

- (c) A workflow's `linger` takes precedence over its worker's.

## Leaving and dying

**§ <a id="dh7y75pvn">dh7y75pvn</a> A worker that leaves lets the steps in flight end within `shutdown_grace`, then interrupts those still running.**

- (a) `serve()` leaves on SIGTERM or Ctrl-C in every host.

- (b) A step that returned within the grace is recorded.

- (c) In Rust a worker dropped without a shutdown stops serving as one that left.

**§ <a id="pgv9r1j12">pgv9r1j12</a> A worker whose loop dies logs the error at once, and fails with it the `result` waits in progress through the same `Substantial`, while later waits go on.**

- (a) `alive` is whether its loop runs, and `error` the error that killed it, else none.

- (b) A store that fails never stops a worker: a failed operation drops the replay and the run is tried again.

A loop that dies is started again at once, with no delay of its own: a run whose replay killed it stays under the lease of the dead loop's id, so the new loop takes it over only once that lease expires, as after a crash, and the run's own retries space its attempts. A new id keeps a step of the dead loop still running in a thread from sharing a lease with the new loop. A loop that dies before it served anything would die again at once, a `ConfigError` of its start among them, so the worker stays dead.

- (c) When its loop dies once it has answered a scan or begun a replay, a worker starts a new loop at once under a new id, and the runs of the dead loop are taken over as after a crash.

- (d) If its loop dies before it has answered a scan or begun a replay, then the worker stays dead with that error.

Two workers' clocks may differ by up to `claim_skew` ([ry26kkc7v.b](#ry26kkc7v)). A worker whose clock is further behind would decide timers, timeouts and claims against a past that the run's history has already passed, so it leaves the run to a worker whose clock is right, rather than take it over.

**§ <a id="kr6b4hm8k">kr6b4hm8k</a> A worker whose clock is behind the time of a run's last segment by more than `claim_skew` leaves the run alone, its wakeups kept for another worker, and never takes it over.**

## Waking

**§ <a id="c46hgkfse">c46hgkfse</a> A start or a send through a `Substantial` wakes that `Substantial`'s workers serving the run's workflow at once, to list that workflow alone, without a request.**

## Draining

A worker a CronJob starts every few minutes needs to serve what is due and exit, with nothing listing the store between two jobs (I-18, [Integration](../integration.md#a-worker-run-by-a-kubernetes-cronjob)). Which durations `drain` refuses is in the reference (I-18).

**§ <a id="cjtegwkna">cjtegwkna</a> `drain(within=)` drains to the host's now plus `within`, starting the worker if it was not, so a process can serve what is due by then and exit.**

- (a) It raises the worker's error if the worker died.

What a drain serves and when it stops is [the agent's](core/lifecycle.md).

A program that runs a worker for one command, such as a tool started by hand, wants everything done that can be done now, and then to know why something is not. What can be done now is what a drain within zero serves, the runs its own work starts included. What is left waits on a time, a message or another worker, and only the last is invisible to the program: a run another worker holds looks like any other.

**§ <a id="z9vdfgcg9">z9vdfgcg9</a> `settle()` drains to the host's now, then names each run due that another worker holds, with that worker and when its lease ends.**
