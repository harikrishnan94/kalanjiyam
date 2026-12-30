#!/usr/bin/env bash
# Checks the client contract in api/kalanjiyam_client.qnt. Needs Node.js and
# Java 21. Quint downloads its model checker on the first run.
set -euo pipefail
cd "$(dirname "$0")/.."

readonly logs=tmp/client_api
mkdir -p "${logs}/node"
npm install --silent --no-save --prefix "${logs}/node" @informalsystems/quint@0.35.1
export OUT_DIR="${logs}/apalache"
readonly quint="${logs}/node/node_modules/.bin/quint"

# Goes through every state of a module in client_api.qnt. The result must be
# "ok" or "violation". Checks that run at the same time need different ports.
expect() {
  local port=$1 result=$2 module=$3 invariant=$4
  local log="${logs}/${module}-${invariant}.log"
  "${quint}" verify tests/client_api.qnt --backend=tlc --main="${module}" \
    --invariant="${invariant}" --server-endpoint="localhost:${port}" >"${log}" 2>&1 || true
  if grep --quiet "^\[${result}\]" "${log}"; then
    echo "passed: ${module} ${invariant} (${result})"
  else
    echo "FAILED: ${module} ${invariant} is not \"${result}\", see ${log}"
    return 1
  fi
}

"${quint}" typecheck tests/client_api.qnt
"${quint}" test tests/client_api.qnt --main=examples

# This one comes first and alone, because it can download the model checker.
expect 8822 ok scans_ok safe

checks=()
expect 8823 ok transactions_ok safe & checks+=($!)
expect 8824 ok retries_ok safe & checks+=($!)

# The scenarios reach the states that matter.
expect 8825 violation transactions_ok noTwoCommits & checks+=($!)
expect 8826 violation retries_ok noUploadCommitsAfterAnother & checks+=($!)

# Clients that break a rule of the contract lose its promises.
expect 8827 violation transactions_that_test_only_seen_keys safe & checks+=($!)
expect 8828 violation retries_with_new_commit_by safe & checks+=($!)
expect 8829 violation scans_at_changing_versions safe & checks+=($!)

failed=0
for check in "${checks[@]}"; do
  wait "${check}" || failed=1
done
exit "${failed}"
