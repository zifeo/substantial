export type Child<T = any> = {
  chain: (self: Child<T>) -> string,
  done: (self: Child<T>) -> boolean,
  result: (self: Child<T>) -> T,
  cancel: (self: Child<T>, reason: string) -> (),
  send: (self: Child<T>, name: string, value: any, options: { id: string? }?) -> (),
}

export type Context = {
  all: (self: Context, branches: { () -> any }) -> { any },
  race: (self: Context, branches: { () -> any }) -> any,
  chain: (self: Context) -> string,
  handle: (self: Context, name: string, handler: (value: any) -> ()) -> (),
  handle_all: (self: Context, handlers: { [string]: (value: any) -> () }) -> (),
  saga: <T>(self: Context, steps: () -> T) -> T,
  rollback: (self: Context, reason: string) -> never,
  poll: <T>(self: Context, try: () -> T?, options: { every: number, timeout: number }) -> T?,
  schedule: (self: Context, turn: (at: number) -> boolean?, options: { upgrade: boolean? }?) -> (),
  log: (
    self: Context,
    level: "trace" | "debug" | "info" | "warn" | "error",
    message: string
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
  wait_until: (self: Context, holds: () -> boolean, options: { timeout: number? }?) -> boolean,
  iterate: <S>(self: Context, first: S, options: { upgrade: boolean? }?) -> () -> S,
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
declare function object(): { [string]: any }
declare function minutes(n: number): number
declare function hours(n: number): number
declare function days(n: number): number
declare function fail(kind: string, message: string): never
