import { Files, Guest, type Language } from "./index.js";

declare const FileReaderSync: new () => { readAsArrayBuffer(file: Blob): ArrayBuffer };
type Image = { language: Language; module: WebAssembly.Module; text: number };
const restore = (image: Image) => new Guest(image.language, image.module, image.text);

type Job = {
  engine: Image;
  python?: Image;
  javascript?: Image;
  luau?: Image;
  source: string;
  input: unknown;
  outputs: string[];
  manifest?: Record<string, number>;
  blobs?: Record<string, Blob>;
  maxFile?: number;
  maxTotal?: number;
  readOnly?: boolean;
};
type Send = (result: unknown) => void;

async function run(data: Job, send: Send, collect: () => Promise<void>) {
  let files: Files | undefined;
  try {
    const manifest = data.manifest;
    if (manifest) {
      // § bxfh6cg5v@fa3hk
      const reader = data.blobs && new FileReaderSync();
      files = await Files.create(
        manifest,
        (path) => {
          if (reader) return new Uint8Array(reader.readAsArrayBuffer(data.blobs![path]));
          const buffer = new SharedArrayBuffer(4 + manifest[path]);
          const status = new Int32Array(buffer, 0, 1);
          send({ path, buffer });
          Atomics.wait(status, 0, 0);
          if (Atomics.load(status, 0) !== 1) throw new Error("file unavailable");
          return new Uint8Array(buffer, 4).slice();
        },
        { maxFile: data.maxFile, maxTotal: data.maxTotal, readOnly: data.readOnly },
      );
    }
    const { turn } = restore(data.engine).start(data.source, data.input, {
      files,
      python: data.python && restore(data.python),
      javascript: data.javascript && restore(data.javascript),
      luau: data.luau && restore(data.luau),
      onPrint: (chunk) => send({ chunk }),
    });
    const outputs: Record<string, Uint8Array> = Object.create(null);
    if (turn.end && "Done" in turn.end && files && data.outputs.length) {
      // Read the embedder's requested outputs after the execution budget is settled.
      send({ completed: true });
      await collect();
      for (const path of new Set(data.outputs)) outputs[path] = files.read(path);
    }
    send({ ...turn, outputs });
  } catch (error) {
    send({ error: String(error) });
  } finally {
    files?.close();
  }
}

if (typeof self === "undefined") {
  const threads = "node:worker_threads";
  const { parentPort }: typeof import("node:worker_threads") = await import(threads);
  if (!parentPort) throw new Error("expected a worker");
  // Stay alive for the supervisor's final CPU measurement.
  parentPort.on("message", () => {});
  parentPort.once("message", (data) =>
    run(
      data,
      (value) => parentPort.postMessage(value),
      () => new Promise<void>((resolve) => parentPort.once("message", () => resolve())),
    ),
  );
  parentPort.postMessage({ ready: true });
} else {
  self.onmessage = ({ data }) =>
    run(
      data,
      (value) => self.postMessage(value),
      () =>
        new Promise<void>((resolve) => {
          self.onmessage = () => resolve();
        }),
    );
}
