import type { Turn, HostFunction } from "./index.js";
export class Trap extends Error {}
export class TextLimit extends Error {}
export class MemoryLimit extends Error {}
export function instance(
  image: { module: WebAssembly.Module; prepared: boolean },
  options: {
    functions: Record<string, HostFunction>;
    textLimit: number;
    onPrint?: (chunk: string) => void;
  },
): {
  lines(): string[];
  start(source: string, input: unknown, options: object): Turn;
  answer(id: number, result: unknown): Turn;
  fail(id: number, kind: string, message: string): Turn;
  again(input: unknown): Turn;
  memory(): WebAssembly.Memory;
};
