import { Workspace } from "../dist/fs/guestbox_fs.js";
import { initialize } from "./limits.js";

export interface Entry {
  name: string;
  size: number;
  dir: boolean;
}
export interface FileOptions {
  wasm?: Uint8Array<ArrayBuffer>;
  maxFile?: number;
  maxTotal?: number;
  readOnly?: boolean;
}

export class Files {
  readonly #workspace: Workspace;

  static async create(
    manifest: Record<string, number>,
    read: (path: string) => Uint8Array,
    options: FileOptions = {},
  ): Promise<Files> {
    const { maxFile = 8 << 20, maxTotal = 64 << 20, wasm } = options;
    if (
      ![maxFile, maxTotal].every(Number.isSafeInteger) ||
      maxFile <= 0 ||
      maxFile > maxTotal ||
      maxTotal > 0xffffffff
    )
      throw new RangeError("expected 0 < maxFile <= maxTotal <= 4294967295");
    const entries = Object.entries(manifest);
    if (!entries.every(([, size]) => Number.isSafeInteger(size) && size >= 0))
      throw new TypeError("invalid file size");
    await initialize(wasm);
    return new Files(
      new Workspace(JSON.stringify(entries), read, maxFile, maxTotal, options.readOnly ?? false),
    );
  }

  private constructor(workspace: Workspace) {
    this.#workspace = workspace;
  }

  request(operation: string, path: string, value: unknown = null): unknown {
    return JSON.parse(this.#workspace.request(JSON.stringify([operation, path, value])));
  }

  /** @internal Parse interpreter arguments against this working copy. */
  command(name: string, args: unknown[]): [string, unknown] {
    return JSON.parse(this.#workspace.command(name, JSON.stringify(args)));
  }

  list(path = ""): Entry[] {
    return this.request("list", path) as Entry[];
  }

  read(path: string): Uint8Array {
    // § bxfh6cg5v@4arv9
    const value = this.request("read", path) as string | { base64: string };
    if (typeof value === "string") return new TextEncoder().encode(value);
    return Uint8Array.from(atob(value.base64), (c) => c.charCodeAt(0));
  }

  write(path: string, data: string | Uint8Array): void {
    // § bxfh6cg5v@29ntp
    if (typeof data === "string") {
      this.request("write", path, data);
      return;
    }
    let text = "";
    for (let i = 0; i < data.length; i += 8192)
      text += String.fromCharCode(...data.subarray(i, i + 8192));
    this.request("write", path, { base64: btoa(text) });
  }

  close(): void {
    this.#workspace.free();
  }
}
