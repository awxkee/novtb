// Loads the `wasm_smoke` example with no imports and runs it.
import { readFileSync } from 'node:fs';

const { instance } = await WebAssembly.instantiate(readFileSync(process.argv[2]), {});
const failed = instance.exports.novtb_smoke();
if (failed !== 0) {
  console.error(`novtb_smoke: check ${failed} failed`);
  process.exit(1);
}
console.log('novtb_smoke: ok');
