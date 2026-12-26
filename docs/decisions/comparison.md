# The comparison with DBOS

A number alone says little of a durable execution library: whether a step is slow depends on the machine, the store and what the step must survive. DBOS is the closest neighbour: a library too, with no server of its own, on Postgres or SQLite, in Python and TypeScript among others. Measuring the stability and the speed of Substantial against it, on the same databases, shows what the shared structure of the [SQL stores](adapters/sql.md) costs.

A first comparison by hand showed what it is worth and how it misleads. On a machine loaded by other work, the same scenario ran from 7 to 28 runs a second, so times compare only when both engines take turns. What did not move with the load told more: 42 ms of processor time for a run of 10 steps in the Python host with no store at all, half of it in the binding that calls the core, against 22 to 25 ms for DBOS with its database; and the bytes of the database's log.

## What is compared

`dev/compare/run.py` runs it. Its conditions are the same for both engines.

**§ <a id="mpyp0pt7h">mpyp0pt7h</a> The comparison runs the same workflows on Substantial and on DBOS, in the same language, on the same database, and reports each measure for both.**

- (a) The two engines take turns, round after round, and a time is reported as the median of the rounds with its spread.

- (b) Each engine runs with its default durability, and a report names the version of each engine, of the database and of the runtime, the machine and its load.

## Scenarios

Speed is half of the question, stability the other, so two scenarios kill a worker. In each, a worker starts its runs and awaits them in its own process, as both engines let a service do.

| Scenario | Measures |
|---|---|
| runs of 10 steps of 200 bytes, one at a time, then 100 at once | time, processor time and Postgres log of a run, runs per second |
| runs of 100 steps of 2 KB, one at a time, then 20 at once | the same |
| a worker killed in the middle of 20 runs, then started again | time until every run ended, steps run more than once |
| the same, never started again, another worker alive | the same, within 2 minutes; without its Conductor, DBOS documents a [manual recovery](https://docs.dbos.dev/production/workflow-recovery) |

At once, DBOS hands a client in the worker's process the end of its own task, while Substantial's `result` reads the store at each commit, so the runs per second hold that difference too.

Two more were proposed and are not built: clients waiting from a process of their own, which measures how often each engine polls, and the database killed under load.
