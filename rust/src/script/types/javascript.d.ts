/** A call that failed: `kind` tells which failure, `details` the rest of it. */
declare class Failure extends Error {
  readonly kind: string;
  readonly details?: any;
}

/** Ends the run failed, where any other error of the script blocks it until it is corrected. */
declare class Fail extends Error {
  constructor(kind: string, message: string);
  readonly kind: string;
}

declare function minutes(n: number): number;
declare function hours(n: number): number;
declare function days(n: number): number;

interface Child<T = any> {
  readonly chain: string;
  done(): boolean;
  result(): Promise<T>;
  cancel(reason: string): Promise<void>;
  send(name: string, value?: any, options?: { id?: string | null }): Promise<void>;
}

/** What a script gets first. A duration is a number of seconds. */
interface Context {
  readonly chain: string;
  readonly log: Readonly<Record<"trace" | "debug" | "info" | "warn" | "error", (line: unknown) => void>>;
  now(): Promise<Date>;
  random(): Promise<number>;
  uuid(): Promise<string>;
  cost(): Promise<any>;
  sleep(seconds: number): Promise<void>;
  sleepUntil(at: Date): Promise<void>;
  receive<T = any>(name: string, options?: { timeout?: number | null }): Promise<T>;
  send(chain: string, name: string, value?: any, options?: { id?: string | null }): Promise<void>;
  publish(key: string, value: any): void;
  patched(id: string): boolean;
  result<T = any>(chain: string, options?: { timeout?: number | null }): Promise<T>;
  child<T = any>(chain: string): Promise<Child<T>>;
  start<T = any>(
    workflow: string,
    input?: any,
    options?: { id?: string; version?: number; budget?: Record<string, number>; abandon?: boolean },
  ): Promise<Child<T>>;
  cancel(reason: string): Promise<never>;
  rollback(reason: string): Promise<never>;
  continueAsNew(input?: any): Promise<never>;
  continueAsNewTo(workflow: string, input?: any, options?: { version?: number | null }): Promise<never>;
  waitUntil(holds: () => boolean, options?: { timeout?: number | null }): Promise<boolean>;
  handle(name: string, handler: (value: any) => void): void;
  handle(handlers: Record<string, (value: any) => void>): void;
  iterate<S = any>(first: any, options?: { upgrade?: boolean }): AsyncGenerator<S, void, void>;
  schedule(options?: { upgrade?: boolean }): AsyncGenerator<Date, void, void>;
  saga<T>(steps: (c: Context) => Promise<T>): Promise<T>;
  poll<T>(attempt: () => Promise<T | null | undefined>, options: { every: number; timeout: number }): Promise<T | undefined>;
  // steps
}

type Workflow<Input = any, Output = any> = (c: Context, input: Input) => Promise<Output>;
