# Script workflows

A workflow written as a text runs in the Rust host from its source, in Luau, JavaScript or Python. Luau came first, and [its notes](luau-workflows.md) say what a script calls, reaches and ends with. This one says what the languages share.

A person writes the language they know, and an agent the ones it was trained on most, which are JavaScript and Python. Each reads a history the others recorded, so the choice of a language binds nobody to it.

**§ <a id="gz3hneh6j">gz3hneh6j</a> A script has the verbs, the kit, the bounds and the history of a workflow whatever its language, and its context gives them under the names and in the forms of that language's own host.**

- (a) A bug of a script keeps the class its language gives the error, and Luau, which has none, gives `LuauError`.

## The type of a step

Copying a type into three languages lets a script branch on a number where the worker gave it text. A run can outlive the worker that first answered it. The same check matters when the answer comes from history.

**§ <a id="jykpjtmsh">jykpjtmsh</a> A kit derives a step's scalar signature from its Rust function and refuses a conflicting scalar declaration.**

- (a) The runner checks scalar arguments before calling the step.

- (b) The runner checks a scalar result in its JSON form before recording success and before giving a recorded value to a script.

The `Contract` of a step covers strings, booleans, numbers, null and their optional forms. The application checks the meaning of a value, such as the range of a probability, and the shape of its own records.

## Where a script runs

An engine of a language is a large program in C, and a flaw of one, reached by a script, would be a flaw of the worker. The first Luau runner was linked into the program, and needed a C++ compiler to build it. WebAssembly keeps an engine in a memory of its own.

**§ <a id="jf7z8nn5j">jf7z8nn5j</a> Every script runs in an engine compiled to WebAssembly, whose memory is the script's alone.**

A compiler in the program would weigh more than the rest of it, and compile the engine again in each process.

**§ <a id="h5zz26e34">h5zz26e34</a> The engine of a language is compiled for the machine as the program is built, and the program loads it without a compiler.**
