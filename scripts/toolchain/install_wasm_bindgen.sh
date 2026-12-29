#!/usr/bin/env bash
set -euo pipefail

version=0.2.130
target=x86_64-unknown-linux-musl
archive="wasm-bindgen-${version}-${target}.tar.gz"
checksum=9687f3bb551b9f66f37ed32a40d7913a00f7962db653054e56857bc306c3227f
destination="${1:-.tools/wasm-bindgen-${version}}"

case "$(uname -s)/$(uname -m)" in
  Linux/x86_64) ;;
  *)
    printf 'wasm-bindgen %s installer does not support %s/%s\n' \
      "$version" "$(uname -s)" "$(uname -m)" >&2
    exit 2
    ;;
esac

temporary_directory="$(mktemp -d)"
trap 'rm -rf "$temporary_directory"' EXIT
archive_path="${temporary_directory}/${archive}"
url="https://github.com/wasm-bindgen/wasm-bindgen/releases/download/${version}/${archive}"
curl --fail --location --silent --show-error "$url" --output "$archive_path"

actual_checksum="$(sha256sum "$archive_path")"
actual_checksum="${actual_checksum%% *}"
if [[ "$actual_checksum" != "$checksum" ]]; then
  printf 'wasm-bindgen archive SHA-256 mismatch for %s\n' "$archive" >&2
  exit 1
fi

unpacked_directory="${temporary_directory}/unpacked"
mkdir "$unpacked_directory"
tar --extract --gzip --file "$archive_path" --directory "$unpacked_directory" --strip-components=1

for binary in wasm-bindgen wasm-bindgen-test-runner wasm2es6js; do
  extracted_binary="${unpacked_directory}/${binary}"
  if [[ ! -x "$extracted_binary" ]]; then
    printf 'wasm-bindgen archive does not contain executable %s\n' "$binary" >&2
    exit 1
  fi
done

mkdir -p "$destination"
for binary in wasm-bindgen wasm-bindgen-test-runner wasm2es6js; do
  install -m 0755 "${unpacked_directory}/${binary}" "${destination}/${binary}"
done

if ! "${destination}/wasm-bindgen" --version | grep -Fq "wasm-bindgen ${version}"; then
  printf 'Installed wasm-bindgen does not report version %s\n' "$version" >&2
  exit 1
fi

printf 'Installed verified wasm-bindgen CLI %s at %s\n' "$version" "$destination"
