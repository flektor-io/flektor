export type {
  WasmCodeRuntimeAdapterOptions,
  WasmCodeWorkerOptions,
} from './code-adapter.js';
export {
  WasmCodeWorker,
  wasmCodeContext,
  wasmCodeRuntimeAdapter,
} from './code-adapter.js';
export type {
  WasmCodePortActivationContext,
  WasmCodePortBridge,
  WasmCodePortRequest,
} from './code-ports.js';
export type { EnvelopeField, EnvelopeKind } from './envelope.js';
export {
  ABI_MAJOR,
  MAX_ENVELOPE_BYTES,
  MAX_ENVELOPE_COUNT,
  encodeEnvelope,
} from './envelope.js';
export type { WasmPortCommandInvoker } from './port-stream.js';
export { assertSafeInteger, WasmPortStreamSession } from './port-stream.js';
export type {
  AbiDescriptor,
  WasmBinding,
  WasmError,
  WasmInstance,
  WasmModule,
  WasmPortCallback,
  WasmPortControlReply,
  WasmPortStreamCommand,
  WasmPortStreamEvent,
  WasmVmConstructor,
} from './types.js';
export {
  abiDescriptor,
  abiVersion,
  CoreVm,
  loadGeneratedWasm,
  loadWasm,
  WasmVmError,
  WasmVmSession,
} from './vm.js';
