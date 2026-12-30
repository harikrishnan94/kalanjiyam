#!/usr/bin/env bash
# Runs the Quint that the model workflow installed, with Java 21.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
quint="${root}/model/node_modules/.bin/quint"
if [[ ! -x "${quint}" ]]; then
  echo "Quint is not installed. Run: cmake --workflow model" >&2
  exit 1
fi

# Neither system puts this Java on the path if there is another one. Without it,
# use the Java that is there.
if [[ "$(uname)" == Darwin ]]; then
  java="$(brew --prefix openjdk@21 2>/dev/null || true)/bin"
else
  java="$(echo /usr/lib/jvm/java-21-openjdk-*/bin)"
fi
if [[ -x "${java}/java" ]]; then
  export PATH="${java}:${PATH}"
fi

# The model checker writes its logs here.
export OUT_DIR="${root}/build-model/apalache"
exec "${quint}" "$@"
