# Luau workflows

A person or an agent that writes one workflow for one task wants to write it, run it and correct it, without a toolchain. A Wasm workflow ([Wasm workflows](wasm-workflows.md)) is compiled before it runs, which suits code published once and run many times. A script suits the other case: a source text is the workflow, and it runs as it is. Luau is chosen among the languages that embed in a Rust program: its calls suspend from inside a function, so a script waits without `async` or `await`, and its types are written in the source and checked by its own tools. JavaScript and Python have runners of the same form, and what the three share is in [the script notes](script-workflows.md).

The runner replays a script against the core as the host replays its own code, in the Rust host alone. The Python and TypeScript hosts already run source text.

## What a script calls

**§ <a id="xvqmavert">xvqmavert</a><a id="ezpsa0z4y"></a> A Luau script is a source that returns its workflow, a function of a context and an input, and its context has the verbs of the Rust host's, under their names and with their meaning, for messages, children, waits, loops, polls, schedules, undos, continuations, sleeps, logs and what a run draws.**

- (a) A duration is a number of seconds, and a time a number of seconds since 1970.

- (b) A step that the embedder gives is the method of the context of its name, and is recorded under it, with the retry, the timeouts and the undo the embedder set.

- (c) `c:all` runs the functions of a list side by side, in turns that every replay repeats, and gives what they return in their order, or raises the first error one of them raises.

- (d) A failure that leaves `c:saga` undoes its steps, as in the hosts, and an error that would block the run undoes nothing and blocks it, even caught, so it goes on from there once the script is corrected.

- (e) `c:race` runs them so until one ends, and gives what it returns or raises its error; the others stop where they wait.

A script is one line of code after another, and `c:all` and `c:race` are where it runs several at once: two steps, or a step beside a message. They take functions rather than calls, as a verb of a script waits where it is called.

An undo is an effect, so it belongs to the embedder, beside the step it undoes. A script says only which steps stand or fall together. An undo that ran is in the history, which a corrected script would no longer match: so a bug of the script, a verb given what it refuses included, leaves the steps of its saga as they are.

A handler takes a message, and a predicate given to `wait_until` is asked again, after each event, outside the script's own thread, so neither can wait. Luau would answer with an error about a boundary of its own, which tells the author nothing.

**§ <a id="zzag4p3v4">zzag4p3v4</a> A function that a script gives to `wait_until` may ask whether a child is done and read what the script holds, and one that calls another verb, or fails, blocks the run with an error that names its line.**

- (a) A handler may also publish and log, and one that calls a verb that waits, or fails, blocks the run in the same way.

## What a script reaches

A replay runs the code again, on another machine or another day. Whatever answers otherwise the second time breaks it, and whatever acts repeats its effect. So a script is given what it may use, rather than denied what it may not: a new version of Luau then adds nothing in silence.

**§ <a id="nq6x404d6">nq6x404d6</a> A script reaches the verbs, the steps and functions its embedder gives, and the functions of Luau that answer a replay alike, but for the last digit of those of `math` that the system computes: no clock, no chance, no thread, no file, no network, nothing that depends on the memory collected, and nothing that loads or inspects code.**

- (a) `require` gives the modules its embedder gives, by their exact names.

- (b) ~~The text of a table or a function is its type, without its address.~~

- (c) ~~A table with weak references is refused.~~

The sandbox shows no address and refuses weak references: [guestbox:c6z2qbtq0](../../guestbox/docs/decisions/guests.md#c6z2qbtq0).

That digit may differ between two machines, for `sin` or `exp` as for `x ^ y`, whose exact value no two libraries of a system owe each other.

Luau walks a table by the places its keys have in memory. A table or a function used as a key is placed by its address, others at each replay, and it moves the keys around it: they stay moved once it is removed, so no look at a table tells whether its order is safe. A walk therefore follows an order of the keys themselves. Luau walks by itself, without a call the runner could take over, so the runner rewrites each `for .. in` of the source to go through its own function, the lines kept.

**§ <a id="crjxjh8jy">crjxjh8jy</a> ~~A walk gives the keys of a table in an order of their own, numbers then texts, whatever the table held before, and is an error for a table that has a table, a function or another object as a key.~~**

The sandbox promises it now, to every script of Luau it runs: [guestbox:p1qc187cw](../../guestbox/docs/decisions/guests.md#p1qc187cw).

## Loading

**§ <a id="cx659q59m">cx659q59m</a> The runner loads a script from its source in memory, and refuses with `ConfigError`, naming the line, one that does not compile, that fails as it loads, or that returns no function, before any run starts.**

**§ <a id="g45dkhq03">g45dkhq03</a> A workflow of the embedder's own may run a script within its own run, given the input it chooses, so that one workflow serves every script its runs name.**

As for a Wasm workflow ([c53nbqaa7.a](wasm-workflows.md#c53nbqaa7)), the runner records no script of a run: the embedder finds the same source at every replay, such as in the run's input.

**§ <a id="d0cbwysgx">d0cbwysgx</a> Every replay runs a script in an instance of its own, dropped once the replay ends, so nothing of its memory outlives the replay but what its history records.**

## Values

Luau has one kind of table for a list and an object, and an empty one is neither. An empty table is read as a list, which is what a script most often means by it. An object read from JSON and emptied since stays an object, `object()` makes an empty one, and an input or a loop's state is always an object. A JSON null is `nil`, so a field that holds one is absent, as a script expects. Inside a list a `nil` would cut the list short, so there it is the value `null`.

**§ <a id="w05vv0dbf">w05vv0dbf</a> ~~A value crosses between a script and the runner as JSON, and one that JSON cannot hold is refused with its place in the value, as in every host ([z6zyx22ss](values.md#z6zyx22ss)).~~**

- (a) ~~An empty table is a list, unless it was read from a JSON object, made by `object()`, or stands as an input or a loop's state.~~

- (b) ~~A null is `nil`, and `null` inside a list.~~

- (c) ~~A table with both named fields and items, or with a missing item, is refused.~~

- (d) ~~A whole number up to 2^53 - 1 is written as an integer.~~

How a table reads as JSON is the sandbox's to say: [guestbox:qtna1qrs3](../../guestbox/docs/decisions/guests.md#qtna1qrs3).

**§ <a id="ee2w598yk">ee2w598yk</a> A value that JSON cannot hold is refused at the verb that a script gives it to, with its place in the value, as in every host ([z6zyx22ss](values.md#z6zyx22ss)), and an input or a loop's state is an object even empty.**

## Loops

A loop is written as one, `for state in c:iterate(first) do`, and the script changes the state in place. A state kept as it is in memory would hold what JSON does not, a function or two names for one table, until the turn that compresses the run, where it would be lost or refused.

**§ <a id="bbacdefae">bbacdefae</a> Each turn of `c:iterate` gives the script the state the last one left, read back from its JSON, so a turn finds the same state whether the run was compressed before it or not.**

## Bounds

**§ <a id="ewmweve2j">ewmweve2j</a> A script runs within the bounds its embedder gives: a memory for each of its instances, and a processor time for its code between two verbs that its run records, and one past a bound blocks its run while its worker goes on.**

- (a) The script cannot catch the error of a bound.

- (b) A value whose JSON would take more than the memory is refused.

The time is the processor's and not the clock's, so that a script does not fail because its machine is busy.

A loop may call verbs that record nothing, such as a `wait_until` that already holds: it never ends, so their time counts together. A table held twice in a value is written twice, and one held twice at each of its levels takes a room that doubles at each, which no bound of the instance sees.

## Errors

**§ <a id="vx0hcm53y">vx0hcm53y</a> An error of a verb that leaves a script ends or blocks its run as it would from the code of the host, its type, its cause and its details unchanged.**

- (a) Any other error of a script blocks its run, as a bug of its code.

- (b) `fail(kind, message)` fails the run on purpose.

- (c) The message of an error that leaves a script starts with the script's name and the line it stopped at, the line of its own call for an error inside a module.

**§ <a id="arrjxmqv3">arrjxmqv3</a> `pcall` gives a script a failure of what it asked as a value with its `kind`, its `message` and its `cause`, and lets control flow and the failures of the worker through ([b7wsejcvb](errors.md#b7wsejcvb)).**

- (a) `error` given that value raises the same failure again.

So a script does not clean up after a cancel: the run ends cancelled whatever its code does, and what must be undone then belongs to a step of the host.

## Types

**§ <a id="gymgpvmf8">gymgpvmf8</a> ~~The runner gives the definitions of the verbs, the steps and the functions a script finds, its embedder's included, as text for a type checker, which stays out of the runner.~~**

The checker stayed out while the only one was an editor's, a program beside the embedder's own. A script written by an agent has no editor, and its embedder wants to refuse a wrong one, or hand its mistakes back, before a run meets them. Luau's checker as an engine of Guestbox is one more engine, which a program may leave out. The successor is [d927pmp6q](#d927pmp6q).

**§ <a id="d927pmp6q">d927pmp6q</a> The runner gives the definitions of the verbs, the steps and the functions a script finds, its embedder's included, as text, and checks a script against them where the program asks, so only a program that asks carries a type checker.**

- (a) A check that a bound stops says so, and is never told as a script without mistakes.

- (b) A script that names no types is checked as the function its program calls.

An editor finds such definitions under a name and in a place of its own for each language: Pyright, the checker of VS Code for Python, reads only `__builtins__.pyi`, and JavaScript's checks nothing without a setting. An author should not have to learn them.

**§ <a id="vvx4gk76c">vvx4gk76c</a> The kit writes its definitions, in one call, where the editor of the scripts' language reads them, with the settings by which it checks the scripts.**

- (a) A file that another wrote stays as it is: where it has the name of the definitions the call is refused, and where it has that of the settings they are its own.
