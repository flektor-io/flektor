#!/usr/bin/env bash
set -euo pipefail

version=0.13.8
target=x86_64-unknown-linux-gnu
archive="uv-${target}.tar.gz"
checksum=5acfd9177cfecf0bf87578f059728215ccc884388988f55f7a65041b57387d91
destination="${1:-.tools/uv-${version}}"

case "$(uname -s)/$(uname -m)" in
  Linux/x86_64) ;;
  *)
    printf 'uv %s installer does not support %s/%s\n' \
      "$version" "$(uname -s)" "$(uname -m)" >&2
    exit 2
    ;;
esac

temporary_directory="$(mktemp -d)"
trap 'rm -rf "$temporary_directory"' EXIT
archive_path="${temporary_directory}/${archive}"
url="https://releases.astral.sh/github/uv/releases/download/${version}/${archive}"
curl --fail --location --silent --show-error "$url" --output "$archive_path"

actual_checksum="$(sha256sum "$archive_path")"
actual_checksum="${actual_checksum%% *}"
if [[ "$actual_checksum" != "$checksum" ]]; then
  printf 'uv archive SHA-256 mismatch for %s\n' "$archive" >&2
  exit 1
fi

unpacked_directory="${temporary_directory}/unpacked"
mkdir "$unpacked_directory"
tar --extract --gzip --file "$archive_path" --directory "$unpacked_directory" --strip-components=1

for binary in uv uvx; do
  extracted_binary="${unpacked_directory}/${binary}"
  if [[ ! -x "$extracted_binary" ]]; then
    printf 'uv archive does not contain executable %s\n' "$binary" >&2
    exit 1
  fi
done

mkdir -p "$destination"
for binary in uv uvx; do
  install -m 0755 "${unpacked_directory}/${binary}" "${destination}/${binary}"
done

if ! "${destination}/uv" --version | grep -Fq "uv ${version}"; then
  printf 'Installed uv does not report version %s\n' "$version" >&2
  exit 1
fi

printf 'Installed verified uv %s at %s\n' "$version" "$destination"
