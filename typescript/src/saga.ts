// Rollbacks and sagas (I-10): the core says which steps to undo, the host runs their undos.
import { create } from "@bufbuild/protobuf";
import { ContinuedAsNew, RolledBack, StepFailed, UndoFailed } from "./errors.ts";
import { decodeValue, run } from "./proto.ts";
import { makeCall, type Shared } from "./scheduler.ts";
import { sagaScope } from "./step.ts";

/** Runs each undo as the step the core names, with the retry and timeout of the step it undoes. */
async function runUndos(shared: Shared, undos: run.Called_Undos): Promise<void> {
  for (const u of undos.undos) {
    const found = shared.undos.get(u.call);
    if (found === undefined) throw shared.protocol(`undo of call ${u.call} without an undo`);
    // § a5c1mfs8d.a@28drb
    const options = create(run.StepOptionsSchema, {
      occurrence: u.occurrence,
      timeoutMs: found.timeoutMs,
      ...(found.retry === undefined ? {} : { retry: found.retry }),
    });
    // § end a5c1mfs8d.a
    const call = makeCall({ case: "step", value: { name: u.name, options } });
    // § one j5gf2r47g@4h9fh
    try {
      const body = found.body(decodeValue(u.value));
      await shared.future(call, decodeValue, { body, heartbeatMs: found.heartbeatMs });
    } catch (e) {
      if (e instanceof StepFailed) throw new UndoFailed(u.name, e.failure);
      throw e;
    }
  }
}

export async function rollback(shared: Shared, reason: string): Promise<never> {
  // § zjw5cess8@3z5hd
  const undos = shared.expect(makeCall({ case: "rollback", value: {} }), "undos");
  await runUndos(shared, undos);
  // § one esrj9sk56.c@x19mj
  throw new RolledBack(reason);
}

type Settled<T> = { ok: true; value: T } | { ok: false; error: unknown };

export async function saga<T>(shared: Shared, fn: () => T | PromiseLike<T>): Promise<T> {
  // An inner saga ending without error hands its steps to the enclosing one.
  const parent = sagaScope.getStore();
  const id = shared.expect(makeCall({ case: "sagaBegin", value: { parent } }), "saga");
  let settled: Settled<T>;
  try {
    settled = { ok: true, value: await sagaScope.run(id, fn) };
  } catch (error) {
    settled = { ok: false, error };
  }
  // Continuing as new is no failure: nothing is undone.
  // § one ctp0q370t.a@ww3fs, ctp0q370t.b@j4tp0
  const failed = !settled.ok && !(settled.error instanceof ContinuedAsNew);
  const end = makeCall({ case: "sagaEnd", value: { saga: id, failed, parent } });
  // § ctp0q370t@shnyp
  if (failed) await runUndos(shared, shared.expect(end, "undos"));
  else shared.expect(end, "done");
  if (!settled.ok) throw settled.error;
  return settled.value;
}
