# Waiting

A run waits without holding a process: on a sleep, a message, or a predicate over its state (I-8). A wait is resumed by a later replay, maybe on another worker with another clock, so the instants a wait depends on are fixed the first time its call runs: "a sleep's end is fixed when it first runs, and its firing is recorded, so a replay never sleeps again and a worker with a slow clock replays it the same" (I-8). The core fixes those instants and resolves a wait whose time passed; the host evaluates the predicates, builds `receive` from them, and checks durations.

## Sleeping and predicates

A `wait_until`'s timeout is fixed when the call first runs, as a sleep's end, so "a loop that waits again after each message gets a new timeout from each call, which makes a debounce" (I-8; [Integration](../integration.md#a-durable-debounce)). Passed first, it makes the call return false (I-8). When the host evaluates the predicates is stated in [k3zma9hjs](hosts.md#k3zma9hjs).

`wait_until` returns true once its predicate holds, and the host evaluates the predicates after each message, child end and timer ([k3zma9hjs.a](hosts.md#k3zma9hjs)).

## Receiving

A `receive` takes one message out of the stream of a name, where a handler sees all of them (I-9). A message's value may itself be `None`, "so no value stands for none": a timeout raises (I-8). A timed and an untimed `receive` of one name pending at once are refused, as "which one a message goes to would depend on the order of the code's branches" (I-8).

**§ <a id="p6tzbmjaq">p6tzbmjaq</a> `receive(name)` returns the next message of its name that no `receive` took yet, and with a timeout raises `WaitTimeout` once the timeout passed with none.**

- (a) A `receive` with a timeout and one without, of the same name, pending at the same time in one run raise `InvalidArgument`.

- (b) A `receive` that the code gave up, dropped in Rust, Wasm and Lua or cancelled in Python, takes no message, and one it was given and the code did not take goes to the next.

A `receive` with a timeout is a `wait_until` on the messages of its name, so its timeout is fixed when it first runs, and once `WaitTimeout` is caught the code may wait again (I-8).

A loop that waits for a job or a tick drops the `receive` that lost at each turn. If that one still took the next job, the job would be lost without a word. A promise of TypeScript cannot be dropped, so a loop keeps the one that lost and races it again.

## Durations

A deadline is passed as `deadline - await c.now()`, once checked not negative (I-8). Where each host refuses a negative duration is in the reference (I-8).

A duration has a bound as well: 2^53 - 1 milliseconds, the largest integer TypeScript holds exactly, as for every integer of a value. Past about 2^63 milliseconds, a deadline counted from now no longer fits the core's 64 bits, and a longer sleep would stop the worker instead of failing its run; a Wasm workflow, published apart from its worker, could give one.

**§ <a id="b60bm4szk">b60bm4szk</a> A duration the workflow code gives a verb is at most 2^53 - 1 milliseconds, and a longer one raises `InvalidArgument`.**

- (a) A duration given anywhere, to a verb, a retry policy or a setting, that taken to the microsecond is not a whole number of milliseconds raises `InvalidArgument`; a Rust workflow's step or heartbeat timeout, given at its declaration, panics with that error instead.

A message may renew an idle period while a decision still has a fixed due date.

**§ <a id="c30h88akm">c30h88akm</a> A lifetime bounds each message wait by the earliest of its configured idle timeout and any supplied deadline, measured on the workflow clock.**
