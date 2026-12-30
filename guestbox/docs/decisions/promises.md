# What Guestbox promises

A program often has to run code that its author did not write: a tool an agent wrote a minute ago, a rule a customer edits, a workflow kept as text. Substantial's runners are the first case. They do two jobs at once, the sandbox and the workflow's verbs, and only the second knows of workflows. This library is the first job alone.

Three ways were tried on 28 December 2026 before this one. eryx, a sandbox of CPython and QuickJS, holds its users at one exact version of its Wasm engine, takes the time and the chance from the machine, and bounds the wall's time. Monty, a Python written in Rust, ran 15 of 37 common snippets. MicroPython ran 17. The engines people know, CPython and QuickJS-NG, ran 37 of 37 and 21 of 25, so those are the guests here, each a plain WebAssembly module with four functions. One module serves a host in Rust, Python or Node.

## A machine of turns

**§ <a id="qxt22jdjp">qxt22jdjp</a> A script is a machine of turns: started with its source and its input, it computes until it waits for the answers of the calls it made or ends, and each turn gives the embedder those calls or that end.**

- (a) The embedder answers one call at a time, in the order it chooses, and each answer gives the next turn.

- (b) The embedder may drop a script at rest at any time. Started again and given the same answers in the same order, it makes the same calls.

- (c) A script that ends stops there: a call it made and still waits for keeps nothing of it alive.

- (d) If a script waits while no call of its own is left unanswered, then its turn ends it with an error that says so.

An embedder takes a script from someone who should hear at once that it cannot run, and not at its first use.

**§ <a id="cyfygr4fc">cyfygr4fc</a> An embedder may check a script without calling it: its modules compile, it loads, and it gives its entry, or the check says what is wrong and at which line.**

That check runs the script's first lines and no more. A call with the wrong argument, or a name written wrong in its function, shows once the script meets it, maybe days later. The type checker of its language finds both beforehand, and is as large as the engine that runs it.

**§ <a id="akh9wxdm1">akh9wxdm1</a> Where its embedder asks, a script and the modules it imports are checked against the types of what the embedder gives, by the checker that the script's language is known with, and each mistake comes with its module, its line and its column.**

- (a) If a bound stops the check, then it ends as stopped by that bound, apart from a script without mistakes.

- (b) If the definitions of the embedder do not load, then the check says so of them, apart from the mistakes of the script.

- (c) A script is checked in full, whatever its comments ask of the checker.

- (d) Where the embedder gives the type of the entry, a script that names no types is checked as the function its program calls, and a value that a call or a module gives it is checked by its type. If that type is `any` or not known, then the check says so as a mistake.

- (e) The checker is an engine of its own, so only a program that names it carries it.

A function called many times spends most of each call on its start, and a cache it fills is lost with it. A program that serves many customers wants the opposite, nothing passed from one call to the next. The embedder chooses, call by call.

**§ <a id="aqwp37e26">aqwp37e26</a> When a script ended with its value, its embedder may call its function again with another input, and the function finds its globals and its modules as the calls before left them.**

- (a) What the call before still waited for is given up before the next one begins.

- (b) If an error or a bound ended the script, then the embedder starts it anew, since its globals may be half changed.

A call that lost a race stays a call of the script in JavaScript, where a promise has no way to be given up, and the script may await it again. Python cancels.

**§ <a id="qa8xwrndm">qa8xwrndm</a> When a script cancels a call, its turn names that call, and the embedder's answer to it is no longer awaited.**

## What a script reaches

**§ <a id="zdv5x0p53">zdv5x0p53</a> A script reaches the functions its embedder gives it and its language's own library, and nothing of the machine: files, network, processes and other scripts are outside.**

- (a) A value crosses as JSON, and the bytes in it as `{ "base64": ".." }`. Any other value that JSON cannot write fails the call or the end that carries it, and names what it was.

- (b) The lines a script prints come back with the turn that printed them, also when a bound ends the script in that turn.

What a command of the shell writes through a redirection or a pipe is not printed yet: it goes to the command's end, and only then out.

**§ <a id="vmfvkxbj3">vmfvkxbj3</a> The time, the chance and the environment a script reads are the ones its embedder gives, so two runs given the same read the same.**

- (a) Where the embedder gives no time or no chance, then reading one is an error of the script that says which.

- (b) If a script asks to wait and its embedder gives no call `sleep`, then the wait is an error of the script that says so.

The shell is the exception that its engine leaves: without a chance, `$RANDOM` gives every script the same series.

The environment is for configuration. A script can send whatever it reads, so a secret stays with the embedder, which adds it to the request it makes.

**§ <a id="hkmgvk9k6">hkmgvk9k6</a> Where its embedder gives the call `http`, each request a script makes with the client of its language is that call, and so is each redirect it follows, so the embedder allows or refuses every address.**

## Errors

**§ <a id="vzwgkqdvr">vzwgkqdvr</a> A script's own failure ends it with the class of the error, its message, and the line of the script it came from.**

- (a) The failure an embedder gives as an answer is an error the script can catch, with its kind and its message.

- (b) If that failure leaves the script uncaught, then the end names the call it answered.
