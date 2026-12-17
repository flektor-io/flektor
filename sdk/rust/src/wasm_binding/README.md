# Private Wasm binding

This is a thin, private reference binding for `flektor-sdk-shared-core`.
It exports byte buffers, phases, the shared ABI version and the versioned port
callback ABI. The callback is supplied by the embedding JavaScript host; the
binding does not embed Node/V8 or assign command indexes. Unary calls and
flow-controlled stream commands use the same JSON callback boundary.

Reproducible build profile:

```bash
SOURCE_DATE_EPOCH=0 cargo build -p flektor-sdk --no-default-features --features bindings \
  --target wasm32-unknown-unknown --profile release-size --locked
wasm-bindgen --target experimental-nodejs-module --out-dir out \
  target/wasm32-unknown-unknown/release-size/flektor_sdk.wasm
wasm-opt -Oz out/flektor_sdk_bg.wasm -o out/flektor_sdk_bg.optimized.wasm
sha256sum out/flektor_sdk_bg.optimized.wasm
```

The TypeScript SDK generator pins `wasm-bindgen-cli` 0.2.130 and Binaryen 133. It uses
`release-size`, sets `SOURCE_DATE_EPOCH=0` for child processes, and optimizes the generated module
with `wasm-opt -Oz`.
