#!/usr/bin/env bash
# Installs all development tools with Homebrew, on macOS and Linux.
set -euo pipefail

if ! command -v brew >/dev/null; then
  echo "Install Homebrew first: https://brew.sh" >&2
  exit 1
fi

export NONINTERACTIVE=1 HOMEBREW_NO_ASK=1
brew install cmake lld llvm@23 ninja node openjdk@21 protobuf
