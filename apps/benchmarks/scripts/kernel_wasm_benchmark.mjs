// Measures the packaged kernel Wasm module on the pure-chain workload of the Rust short suite.
// Usage: node kernel_wasm_benchmark.mjs <directory containing flektor_kernel_wasm.js and _bg.wasm>
import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const directory = resolve(process.argv[2] ?? '');
const module = await import(pathToFileURL(resolve(directory, 'flektor_kernel_wasm.js')).href);
await module.default({
  module_or_path: await readFile(resolve(directory, 'flektor_kernel_wasm_bg.wasm')),
});
const { WasmKernelDefinition } = module;
const NOW = '2026-01-01T00:00:00Z';
const BATCHES = 5;
const RUNS_PER_BATCH = 20;

function chain(nodes) {
  const ids = [...Array(nodes).keys()].map((index) => `n${String(index).padStart(3, '0')}`);
  return JSON.stringify({
    api_version: '1.0.0',
    workflow: { id: 'chain', entry: [ids[0]], response_node: ids[nodes - 1] },
    nodes: ids.map((id, ordinal) => ({
      id,
      operation: 'mapping',
      input: { value: '@event.value', ordinal },
    })),
    edges: ids.slice(1).map((id, index) => ({ from: ids[index], to: id })),
  });
}

function runOnce(definition, nodes) {
  const run = definition.start('{"value":"x"}', 'exec-1', NOW, '{}', '{}');
  const step = JSON.parse(run.next_step());
  run.dispose();
  const output = step.ok && step.value?.type === 'completed' ? step.value.output : undefined;
  if (output?.ordinal !== nodes - 1 || output?.value !== 'x') {
    throw new Error(`wrong kernel result for ${nodes} nodes: ${JSON.stringify(step)}`);
  }
}

function median(values) {
  return [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];
}

const report = {};
for (const nodes of [10, 50, 200]) {
  const document = chain(nodes);
  const compile = [];
  for (let batch = 0; batch < BATCHES; batch += 1) {
    const started = performance.now();
    new WasmKernelDefinition(document, '', {}).dispose();
    compile.push(performance.now() - started);
  }
  const definition = new WasmKernelDefinition(document, '', {});
  const runs = [];
  for (let batch = 0; batch < BATCHES; batch += 1) {
    const started = performance.now();
    for (let run = 0; run < RUNS_PER_BATCH; run += 1) runOnce(definition, nodes);
    runs.push(((performance.now() - started) / RUNS_PER_BATCH) * 1000);
  }
  definition.dispose();
  report[nodes] = {
    compileMicrosMedian: Math.round(median(compile) * 1000),
    runMicrosMedian: Math.round(median(runs)),
  };
}
console.log(JSON.stringify({ workload: 'pure-chain', report }, null, 2));
