// Substantial's context for a script of JavaScript, under the names of its TypeScript host. A duration
// is a number of seconds, a time a `Date`.
export default (host, { atRest, fail }) => {
  const conditions = new Map(), bindings = new Map();
  let keys = 0, scheduled = false;
  const asDate = (seconds) => new Date(Math.round(seconds * 1000));
  const toSeconds = (at, verb) => {
    if (at instanceof Date) return at.getTime() / 1000;
    throw new TypeError(`${verb} takes a Date`);
  };
  const isFunction = (f, verb) => {
    if (typeof f !== "function") throw new TypeError(`${verb} takes a function`);
  };

  class Fail extends Error {
    constructor(kind, message) {
      super(message);
      this.name = this.kind = kind;
      host.failing(kind, message);
    }
  }
  const globals = { Fail, minutes: (n) => n * 60, hours: (n) => n * 3600, days: (n) => n * 86400 };
  for (const name of Object.keys(host))
    if (name.startsWith("fn:")) globals[name.slice(3)] = host[name];
  for (const name of Object.keys(globals))
    if (name in globalThis) throw new TypeError(`a script cannot call a function as ${name}()`);
  for (const [name, value] of Object.entries(globals)) Object.defineProperty(globalThis, name, { value });

  class Child {
    constructor(chain) {
      this.chain = chain;
      Object.freeze(this);
    }
    done() {
      return host.done(this.chain);
    }
    result() {
      return host.child_result(this.chain);
    }
    cancel(reason) {
      return host.child_cancel(this.chain, reason);
    }
    send(name, value = null, { id = null } = {}) {
      return host.send(this.chain, name, value, id);
    }
  }

  // A condition is asked each time the script rests: only what it heard since could change it.
  atRest(() => {
    let again = false;
    for (const [key, { holds, broke }] of conditions) {
      try {
        if (!holds()) continue;
        host.hold(key);
      } catch (e) {
        broke(e);
        again = true;
      }
      conditions.delete(key);
    }
    return again;
  });

  // The end of a child comes with no call of the script's: this one asks its conditions again.
  let listening = false;
  const listen = async () => {
    listening = true;
    while (conditions.size > 0) await host.heard();
    listening = false;
  };

  const deliver = ({ binding, name, value }) => {
    try {
      bindings.get(binding)[name](value);
    } catch (e) {
      fail(e);
    }
  };
  let delivering = false;
  const listenForMessages = async () => {
    for (;;) deliver(await host.message());
  };

  const context = (saga) => {
    const c = {
      chain: host.chain(),
      log: Object.freeze(Object.fromEntries(
        ["trace", "debug", "info", "warn", "error"].map((level) => [level, (line) => void host.log(level, String(line))]),
      )),
      now: async () => asDate(await host.now()),
      random: () => host.random(),
      uuid: () => host.uuid(),
      cost: () => host.cost(),
      sleep: (seconds) => host.sleep(seconds),
      sleepUntil: async (at) => host.sleep_until(toSeconds(at, "sleepUntil")),
      receive: (name, { timeout = null } = {}) => host.receive(name, timeout),
      send: (chain, name, value = null, { id = null } = {}) => host.send(chain, name, value, id),
      publish: (key, value) => void host.publish(key, value),
      patched: (id) => host.patched(id),
      result: (chain, { timeout = null } = {}) => host.result(chain, timeout),
      child: async (chain) => new Child(await host.child(chain)),
      start: async (workflow, input = {}, options = {}) => new Child(await host.start(workflow, input, options)),
      cancel: (reason) => host.cancel(reason),
      rollback: (reason) => host.rollback(reason),
      continueAsNew: (input = null) => host.continue_as_new(input),
      continueAsNewTo(workflow, input = null) {
        if (arguments.length > 2) throw new TypeError("continueAsNewTo takes a workflow and input");
        return host.continue_as_new_to(workflow, input);
      },
      async waitUntil(holds, { timeout = null } = {}) {
        isFunction(holds, "waitUntil");
        const key = keys++;
        if (!listening) queueMicrotask(listen);
        const broken = new Promise((_, broke) => conditions.set(key, { holds, broke }));
        try {
          return await Promise.race([host.wait_until(key, timeout), broken]);
        } finally {
          conditions.delete(key);
        }
      },
      handle(given, f) {
        const added = typeof given === "string" ? { [given]: f } : { ...given };
        for (const handler of Object.values(added)) isFunction(handler, "handle");
        bindings.set(host.handle(...Object.keys(added)), added);
        // Those consumed so far, before the script goes on.
        for (const message of host.delivered()) deliver(message);
        if (!delivering) listenForMessages();
        delivering = true;
      },
      async *iterate(first) {
        if (arguments.length > 1) throw new TypeError("iterate takes only its initial state");
        let state = await host.iterate(first);
        for (;;) {
          yield state;
          state = await host.boundary(state);
        }
      },
      async *schedule() {
        if (arguments.length) throw new TypeError("schedule takes no arguments");
        if (scheduled) throw new TypeError("c.schedule is called once: it is the workflow's one loop");
        scheduled = true;
        for (;;) yield asDate(await host.fire());
      },
      // The steps called through the context given to `f` are undone when it fails.
      async saga(f) {
        isFunction(f, "saga");
        const key = keys++;
        await host.saga_begin(key, saga);
        let value;
        try {
          value = await f(context(key));
        } catch (e) {
          try {
            // False for a bug of the script, which ends it here, whoever would catch it.
            if ((await host.saga_end(key, [String(e?.name), String(e?.message)])) === false) fail(e);
          } catch (undone) {
            if (undone.kind === "UndoFailed") throw undone;
          }
          throw e;
        }
        await host.saga_end(key, null);
        return value;
      },
      async poll(f, { every, timeout }) {
        isFunction(f, "poll");
        const now = host.now;
        const left = (deadline, at) => Math.round((deadline - at) * 1000) / 1000;
        const deadline = await now() + timeout;
        for (;;) {
          const value = await f();
          if (value !== undefined && value !== null) return value;
          const rest = left(deadline, await now());
          if (rest <= 0) return undefined;
          await host.sleep(Math.min(every, rest));
        }
      },
    };
    for (const name of Object.keys(host))
      if (name.startsWith("step:")) c[name.slice(5)] = (...args) => host[name](saga, ...args);
    return Object.freeze(c);
  };
  return context(null);
};
