# The replay drive

The core decides what a replay does next; each host runs the workflow code, hands it the core's answers one at a time on an executor of its own, evaluates the `wait_until` predicates and writes the code's logs only while the replay is live ([k3zma9hjs](hosts.md#k3zma9hjs)). What is left to each host is what it does with the code where a replay stops: at a suspension and at the end of the function.

## Suspension

When every branch of the function waits, the run is suspended, and nothing runs until the next wakeup (I-1). In Python the code sees it: the host cancels the code's task, so "`finally` blocks and `async with` exits run at every suspension, or for a run that lingers once its worker lets it go, the wakeups it resumes in between running none", while "TypeScript leaves the code's promises pending, and Rust drops its future: nothing reaches the code" (I-20).

**§ <a id="d9818h4m4">d9818h4m4</a> ~~When the core ends a replay idle, the host drops the code where it waits, so no process holds a suspended run.~~**

- (a) ~~Python cancels the code's tasks on the replay's loop, which raises `asyncio.CancelledError` at the `await` each is blocked on.~~

Struck for [qj5m7n52w](#qj5m7n52w): a lingering run's worker keeps its code paused until it lets the run go ([nq3jsk76s](core/lifecycle/leases.md#nq3jsk76s)).

**§ <a id="qj5m7n52w">qj5m7n52w</a> When the core ends a replay idle, the host drops the code where it waits, at once or, for a run that lingers, when its worker lets it go ([nq3jsk76s](core/lifecycle/leases.md#nq3jsk76s)), so no process holds a suspended run past its linger.**

- (a) Python cancels the code's tasks on the replay's loop, which raises `asyncio.CancelledError` at the `await` each is blocked on.

Python code that catches that `CancelledError` and goes on gets a `ProtocolError` at its next call (I-20); what the other control flow looks like in each host is in [errors](errors.md#b7wsejcvb).

## Ends

A run's end is recorded, so every replay must reach it the same way: an error of a Substantial verb is such an outcome, the same at every replay, while any other error is a bug of the code that the next deploy fixes. Failing the run on a bug would end it for good, when a fix could let it finish, so a bug blocks the run instead, and the run is tried again until code that runs it is deployed (I-20). Each try runs again what the history does not hold. A step that ended just before the bug has had its effect: left out of the history, it would charge a card at each try, and an undo that ran would leave the fixed code to go on as if nothing was undone.

**§ <a id="esrj9sk56">esrj9sk56</a><a id="dxgjekysz"></a> The host ends a run with what leaves its workflow function: a value completes it, `Cancelled` cancels it, `ContinuedAsNew` continues it, an error that is a recorded outcome fails it with that error, and any other error blocks the run.**

- (a) A value that does not encode as JSON blocks the run with `Json`, and one past the cap of a value with `ValueTooLarge` ([h8wg39cct.e](values.md#h8wg39cct)).

- (b) In Python, a code task cancelled from outside the code blocks the run with `CancelledError`.

- (c) The `Cancelled` of the run's own `c.cancel` and the `RolledBack` of `c.rollback` record no end: code that catches one ends the run as it then ends it, completed if it returns, while a cancel from outside ends the run cancelled whatever its code does.

- (d) The errors that fail a run are `Fail`, which the code raises to fail its run on purpose with a type and a message of its own, a `StepFailed`, `BudgetExceeded`, `RolledBack`, `UndoFailed`, `HistoryTooLarge`, `RunFailed`, `WaitTimeout`, `RunNotFound` and `RunEnded`.

- (e) A replay that blocks stops the code and its step attempts as a dropped replay does, and logs a warning naming the run and the error.

- (f) A bug of the code blocks the run once the steps that ended before it are recorded, undos included, so no try repeats them, and what the code did after them is not recorded, so a fix may change it.

A fix keeps the steps that ended, as it keeps every recorded one. A saga that a bug left has run its undos, so the fixed code must still undo it: code that no longer does diverges, which tells that its effects are undone. In a Lua script a bug undoes nothing, nor does a Wasm module that traps: the code stops where it stands, and the corrected one goes on inside its saga ([Luau scripts](luau-workflows.md)).

An `UndoFailed` the code catches is no different from any error it catches. A result over the size cap blocks the run ([h8wg39cct.e](values.md#h8wg39cct)), and a `StepFailed` the code lets through keeps the core's details ([r3sd261h4](errors.md#r3sd261h4)).

## Cancellation

A run can be cancelled by a client, by its parent or by itself ([Interfaces](../interfaces.md#i-13-cancellation)). An outside cancel is the message `substantial.cancel`: the run raises `Cancelled` at every call it is blocked on and ends cancelled whatever its code does after ([vmk2ydwta](core/lifecycle.md#vmk2ydwta)). "The code may catch it and still run steps or a rollback", and "Undos are never cancelled" ([Interfaces](../interfaces.md#i-13-cancellation)). A run that ends, cancelled, completed or failed, cancels its children still running but those started with `abandon` ([fca4h4ker](core/lifecycle.md#fca4h4ker)). A step attempt already running when the cancel lands is interrupted, its outcome dropped ([vmk2ydwta.f](core/lifecycle.md#vmk2ydwta)).

A parent's `child.cancel(reason)` cancels a child "as a client's `run.cancel` does", and "It is recorded like a workflow's send" ([Interfaces](../interfaces.md#i-11-starting-other-workflows)). A client's `run.cancel` is in [Clients](clients.md). A reason is a string in every host, and where a host refuses another is in the reference (I-13).

The run's own `c.cancel(reason)` raises `Cancelled(reason)`, in Rust returns it (I-13). That `Cancelled` ends the run as any error that leaves the workflow ([esrj9sk56](#esrj9sk56)): cancelled if it leaves, and as the code ends if the code catches it ([esrj9sk56.c](#esrj9sk56)).

## Divergence

At the first call the history does not answer, the run blocks with `NonDeterminism` ([rbwstdetg](core/history.md#rbwstdetg)): "the host stops the code and the run is blocked" (I-5), until code that matches its history is deployed or the change gets a new version. The replay is dropped there, so no attempt in flight has its outcome recorded, and every host stops the code and its attempts there as it stops them at a dropped replay ([v4n6ja42e.a](steps.md#v4n6ja42e)): "dropping the future and the attempts in flight stops the code where it is" (`rust/src/worker/replay.rs`). A blocked run's error and its next try are kept in its head and its queue's marker ([s8czpwhjh](core/commit.md#s8czpwhjh)), and its status reads `blocked` ([hzew2nw4v](clients.md#hzew2nw4v)).

## Versions served

A worker given only versions of a name leaves the runs of that name without a version to other workers (I-5): which runs a worker takes is the agent's ([d9vmk6y6y.d](core/lifecycle/queue.md#d9vmk6y6y)), and which code replays a run is in [versions](promises.md#pjrbw31h4).
