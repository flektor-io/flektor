use std::env;
use std::fs;

fn main() {
    let mut args = env::args().skip(1);
    let input = args
        .next()
        .expect("usage: componentize <module.wasm> <component.wasm>");
    let output = args
        .next()
        .expect("usage: componentize <module.wasm> <component.wasm>");
    assert!(
        args.next().is_none(),
        "usage: componentize <module.wasm> <component.wasm>"
    );
    let module = fs::read(&input).unwrap_or_else(|error| panic!("read {input}: {error}"));
    let mut encoder = wit_component::ComponentEncoder::default()
        .module(&module)
        .unwrap_or_else(|error| panic!("encode {input}: {error}"));
    let component = encoder
        .encode()
        .unwrap_or_else(|error| panic!("finalize {input}: {error}"));
    fs::write(&output, component).unwrap_or_else(|error| panic!("write {output}: {error}"));
}
