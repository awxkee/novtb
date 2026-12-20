// Runs a `wasm32-wasip1-threads` module under Node, as a cargo runner:
//
//   CARGO_TARGET_WASM32_WASIP1_THREADS_RUNNER="node --no-warnings .github/wasi-threads.mjs" \
//   CARGO_TARGET_WASM32_WASIP1_THREADS_RUSTFLAGS="-C link-arg=--initial-memory=536870912" \
//     cargo test --target wasm32-wasip1-threads
//
// Give the module all the memory it needs up front, as above. In V8, when
// one thread grows a shared memory, another can trap with "memory access out
// of bounds" before it has seen the new size.
//
// Node's WASI has no `wasi_thread_spawn`, so this adds it: every wasm thread
// is a worker with its own instance of the module over one shared memory.

import { WASI } from 'node:wasi';
import { readFileSync, writeSync } from 'node:fs';
import { Worker, isMainThread, workerData } from 'node:worker_threads';
import { fileURLToPath } from 'node:url';

/// Limits of the memory the module imports, read from its import section.
function memoryLimits(bytes) {
  let at = 8;
  const leb = () => {
    let result = 0, shift = 0, byte;
    do {
      byte = bytes[at++];
      result |= (byte & 127) << shift;
      shift += 7;
    } while (byte & 128);
    return result >>> 0;
  };
  const limits = () => {
    const flags = leb(), initial = leb();
    return { initial, maximum: flags & 1 ? leb() : undefined };
  };
  while (at < bytes.length) {
    const section = bytes[at++];
    const size = leb(), end = at + size;
    if (section === 2) {
      for (let left = leb(); left > 0; left--) {
        // `at += leb()` would add to the position from before the read.
        const moduleName = leb();
        at += moduleName;
        const fieldName = leb();
        at += fieldName;
        const kind = bytes[at++];
        if (kind === 0) leb(); // function
        else if (kind === 1) { at++; limits(); } // table
        else if (kind === 2) return limits(); // memory
        else if (kind === 3) at += 2; // global
        else throw new Error(`unknown import kind ${kind}`);
      }
    }
    at = end;
  }
  throw new Error('the module imports no memory; is it a wasip1-threads build?');
}

const script = fileURLToPath(import.meta.url);

function instantiate(shared) {
  const { module, memory, file, args, lastThread } = shared;
  const wasi = new WASI({ version: 'preview1', args: [file, ...args], env: process.env, returnOnExit: true });
  const instance = new WebAssembly.Instance(module, {
    ...wasi.getImportObject(),
    env: { memory },
    wasi: {
      'thread-spawn': (startArg) => {
        const thread = Atomics.add(lastThread, 0, 1) + 1;
        new Worker(script, { workerData: { ...shared, thread, startArg } });
        return thread;
      },
    },
  });
  return { wasi, instance };
}

if (isMainThread) {
  const [file, ...args] = process.argv.slice(2);
  const bytes = readFileSync(file);
  const { wasi, instance } = instantiate({
    module: new WebAssembly.Module(bytes),
    memory: new WebAssembly.Memory({ ...memoryLimits(bytes), shared: true }),
    file,
    args,
    lastThread: new Int32Array(new SharedArrayBuffer(4)),
  });
  process.exit(wasi.start(instance));
} else {
  try {
    const { wasi, instance } = instantiate(workerData);
    wasi.initialize({ exports: { memory: workerData.memory } });
    instance.exports.wasi_thread_start(workerData.thread, workerData.startArg);
  } catch (error) {
    // A trap (a Rust panic aborts) or an exit on this thread. The main
    // thread may be blocked waiting for it, so end the whole process here.
    // Written synchronously: a worker's console goes through the main thread.
    writeSync(2, `wasm thread ${workerData.thread} failed: ${error?.stack ?? error}\n`);
    process.kill(process.pid, 'SIGKILL');
  }
}
