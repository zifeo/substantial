# The bounds of a script

[What Guestbox promises](promises.md) is worth nothing to a program that a script can slow down, fill or stop. A script is hostile until proven otherwise. WebAssembly keeps it inside its own memory. The bounds here keep it inside its own share of the machine.

**§ <a id="pd9bc33r0">pd9bc33r0</a> A script holds at most the memory its embedder allows it, its engine included.**

- (a) If a script asks for more, then it ends at once, whatever it wrote to catch errors.

**§ <a id="bcpsx7j6g">bcpsx7j6g</a> Between two answers, a script computes at most the processor time its embedder allows it.**

- (a) The time is the processor's for that script, and for the functions of the embedder it calls at once, so a busy machine takes none of it, and a script at rest spends none.

- (b) If a script passes it, then it ends at once, whatever it wrote to catch errors.

- (c) Where the embedder says that an answer is worth no new time, the script goes on with the time it had left, so a call refused at once gives a script no way to compute without end.

Wall time was refused: the same script on the same input would end in one run and not in the next, by what else the machine does.

**§ <a id="r5tpbm4r8">r5tpbm4r8</a> No script stops, blocks past its bounds or corrupts the program that runs it: whatever ends a script is an answer to its embedder.**

- (a) A script nested or recursing without end is ended by a bound of its own stack, away from the stack of the program.

A bound that ends a script is no error of the script's code: a retry on the same bounds ends the same way, so the embedder is told which bound it was.

**§ <a id="y7tw4rvkk">y7tw4rvkk</a> The end of a script tells its embedder whether the script ended itself or a bound did, and which bound.**

What a script gives is read by its embedder, outside every bound above. A script that writes its whole memory as brackets, or prints as many empty lines, costs the program several times that memory to read.

**§ <a id="t9rrpf9ak">t9rrpf9ak</a> In one turn, a script gives its embedder at most the text the embedder allows it.**

- (a) What a script prints and asks of the functions is counted apart from its calls and its end, since a shell gives its output as both.
