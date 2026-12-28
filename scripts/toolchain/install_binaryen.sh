#!/usr/bin/env bash
set -euo pipefail

version=133
if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  printf 'Usage: %s [destination]\n' "$0"
  printf 'Install the verified Binaryen %s wasm-opt release.\n' "$version"
  exit 0
fi
destination="${1:-.tools/binaryen-${version}}"
executable="wasm-opt"
case "$(uname -s)/$(uname -m)" in
  Darwin/arm64)
    archive="binaryen-version_${version}-arm64-macos.tar.gz"
    checksum="ad66da82ac13f163e424b1643f16c6dfcccc98b5966296b43e52d3cab04f84a8"
    ;;
  Linux/x86_64)
    archive="binaryen-version_${version}-x86_64-linux.tar.gz"
    checksum="2dc9c7813f5375db93d96ead4b78222fcc3e2677bbb832297af4797782a37489"
    ;;
  Linux/aarch64)
    archive="binaryen-version_${version}-aarch64-linux.tar.gz"
    checksum="89c07ea56faf38d0fbecf36ca8ec0721756716185f265b568e133d427f299bf8"
    ;;
  # Git Bash and MSYS2 report the Windows release in the kernel name.
  MINGW*/x86_64 | MSYS*/x86_64)
    archive="binaryen-version_${version}-x86_64-windows.tar.gz"
    checksum="17a2cbeac6b5693c5fbafab3838d3c65fd9c1eb38b05f5baec6c657e8c84995b"
    executable="wasm-opt.exe"
    ;;
  *)
    printf 'Binaryen %s installer does not support %s/%s\n' "$version" "$(uname -s)" "$(uname -m)" >&2
    exit 2
    ;;
esac

binary="${destination}/bin/${executable}"
if [[ -e "$binary" ]]; then
  if "$binary" --version | grep -Eq "\\b${version}\\b"; then
    printf 'Binaryen wasm-opt %s already installed at %s\n' "$version" "$binary"
    printf 'Put %s/bin on PATH before running the SDK Wasm builds.\n' "$destination"
    exit 0
  fi
  printf 'Refusing to replace existing tool: %s\n' "$binary" >&2
  exit 2
fi
if [[ -e "${destination}/lib" || -e "${destination}/share" ]]; then
  printf 'Refusing to replace existing Binaryen files under %s\n' "$destination" >&2
  exit 2
fi

temporary_directory="$(mktemp -d)"
trap 'rm -rf "$temporary_directory"' EXIT
archive_path="${temporary_directory}/${archive}"
url="https://github.com/WebAssembly/binaryen/releases/download/version_${version}/${archive}"
curl --fail --location --silent --show-error "$url" --output "$archive_path"

if command -v sha256sum >/dev/null 2>&1; then
  actual_checksum="$(sha256sum "$archive_path")"
else
  actual_checksum="$(shasum -a 256 "$archive_path")"
fi
actual_checksum="${actual_checksum%% *}"
if [[ "$actual_checksum" != "$checksum" ]]; then
  printf 'Binaryen archive SHA-256 mismatch for %s\n' "$archive" >&2
  exit 1
fi

mkdir "${temporary_directory}/unpacked"
tar --extract --gzip --file "$archive_path" --directory "${temporary_directory}/unpacked"
extracted_binary="$(find "${temporary_directory}/unpacked" -type f -name "$executable" -print -quit)"
if [[ -z "$extracted_binary" || ! -x "$extracted_binary" ]]; then
  printf 'Binaryen archive does not contain an executable wasm-opt\n' >&2
  exit 1
fi

mkdir -p "${destination}/bin"
extracted_root="$(dirname "$(dirname "$extracted_binary")")"
for directory in lib share; do
  if [[ -d "${extracted_root}/${directory}" ]]; then
    cp -R "${extracted_root}/${directory}" "$destination/"
  fi
done
install -m 0755 "$extracted_binary" "$binary"
if ! "$binary" --version | grep -Eq "\\b${version}\\b"; then
  rm -f "$binary"
  printf 'Installed wasm-opt does not report Binaryen %s\n' "$version" >&2
  exit 1
fi
printf 'Installed Binaryen wasm-opt %s at %s\n' "$version" "$binary"
printf 'Put %s/bin on PATH before running the SDK Wasm builds.\n' "$destination"
