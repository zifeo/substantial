export type Child<T = any> = {
  chain: (self: Child<T>) -> string,
  done: (self: Child<T>) -> boolean,
  result: (self: Child<T>) -> T,
  cancel: (self: Child<T>, reason: string) -> (),
  send: (self: Child<T>, name: string, value: any, options: { id: string? }?) -> (),
}

export type Context = {
  all: (self: Context, branches: { () -> ...any }) -> { any },
  race: (self: Context, branches: { () -> ...any }) -> any,
  chain: (self: Context) -> string,
  handle: (self: Context, name: string, handler: (value: any) -> ...any) -> (),
  handle_all: (self: Context, handlers: { [string]: (value: any) -> ...any }) -> (),
  saga: (self: Context, steps: () -> ...any) -> any,
  rollback: (self: Context, reason: string) -> never,
  poll: (self: Context, try: () -> ...any, options: { every: number, timeout: number }) -> any,
  schedule: (self: Context, turn: (at: number) -> ...any, options: { upgrade: boolean? }?) -> (),
  log: (
    self: Context,
    level: "trace" | "debug" | "info" | "warn" | "error",
    message: any
  ) -> (),
  receive: (self: Context, name: string, options: { timeout: number? }?) -> any,
  send: (self: Context, chain: string, name: string, value: any, options: { id: string? }?) -> (),
  publish: (self: Context, key: string, value: any) -> (),
  start: (
    self: Context,
    workflow: string,
    input: any,
    options: { id: string?, version: number?, budget: { [string]: number }?, abandon: boolean? }?
  ) -> any,
  child: (self: Context, chain: string) -> any,
  result: (self: Context, chain: string, options: { timeout: number? }?) -> any,
  wait_until: (self: Context, holds: () -> ...any, options: { timeout: number? }?) -> boolean,
  iterate: (self: Context, first: any, options: { upgrade: boolean? }?) -> () -> any,
  continue_as_new: (self: Context, input: any) -> never,
  continue_as_new_to: (self: Context, workflow: string, input: any, options: { version: number? }?) -> never,
  cancel: (self: Context, reason: string) -> never,
  now: (self: Context) -> number,
  sleep: (self: Context, seconds: number) -> (),
  sleep_until: (self: Context, time: number) -> (),
  random: (self: Context) -> number,
  uuid: (self: Context) -> string,
  patched: (self: Context, id: string) -> boolean,
  cost: (self: Context) -> any,
  -- steps
}

declare null: any
declare function pcall(f: (...any) -> ...any, ...: any): (boolean, ...any)
declare function xpcall(f: (...any) -> ...any, handler: (e: any) -> ...any, ...: any): (boolean, ...any)
-- What Luau has and a workflow does not.
declare coroutine: nil
declare debug: nil
declare os: nil
declare unpack: nil
declare function object(): { [string]: any }
declare function minutes(n: number): number
declare function hours(n: number): number
declare function days(n: number): number
declare function fail(kind: string, message: string): never
