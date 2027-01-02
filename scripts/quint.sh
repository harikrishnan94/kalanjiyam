#!/usr/bin/env bash
# Runs the Quint that install_dev_tools.sh installed, with Java 21.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
quint="$(brew --prefix)/bin/quint"
if [[ ! -x "${quint}" ]]; then
  echo "Quint is not installed. Run: scripts/install_dev_tools.sh" >&2
  exit 1
fi

# Homebrew does not put this Java on the path. Without it, use the Java that is there.
java="$(brew --prefix openjdk@21 2>/dev/null || true)/bin"
if [[ -x "${java}/java" ]]; then
  export PATH="${java}:${PATH}"
fi

# The model checker writes its logs here.
export OUT_DIR="${root}/build-model/apalache"
# Checks that start together fail if they all try to create this folder.
mkdir -p "${OUT_DIR}/server"
exec "${quint}" "$@"
