#!/usr/bin/env bash
# Build the playground's WebAssembly module into docs/_static/playground.
#
# Cloudflare builds the docs with Python only, so the module is committed.
# Run this after a change to seedkit-core or seedkit-wasm that the playground
# should pick up, and commit the two files it writes.
#
# Needs:
#   rustup target add wasm32-unknown-unknown
#   cargo install wasm-bindgen-cli --version <the wasm-bindgen version in Cargo.lock> --locked
set -euo pipefail
cd "$(dirname "$0")/.."

out=docs/_static/playground
locked=$(awk '/^name = "wasm-bindgen"$/ { getline; gsub(/[^0-9.]/, ""); print; exit }' Cargo.lock)
installed=$(wasm-bindgen --version | awk '{ print $2 }')
if [ "$locked" != "$installed" ]; then
  echo "wasm-bindgen $installed is installed, but Cargo.lock pins $locked." >&2
  echo "Run: cargo install wasm-bindgen-cli --version $locked --locked" >&2
  exit 1
fi

# getrandom reads the browser's randomness. Optimize for size: the module is
# downloaded on every first visit.
RUSTFLAGS='--cfg getrandom_backend="wasm_js"' \
CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
  cargo build -p seedkit-wasm --target wasm32-unknown-unknown --release --locked

wasm-bindgen target/wasm32-unknown-unknown/release/seedkit_wasm.wasm \
  --target web --no-typescript --out-dir "$out"

# Binaryen shrinks the module further when it is installed.
if command -v wasm-opt >/dev/null; then
  wasm-opt -Os "$out/seedkit_wasm_bg.wasm" -o "$out/seedkit_wasm_bg.wasm"
fi

ls -l "$out"/seedkit_wasm.js "$out"/seedkit_wasm_bg.wasm
