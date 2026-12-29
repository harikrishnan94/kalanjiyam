#!/usr/bin/env bash
# Installs Clang 23, its tools, libc++, and lld from apt.llvm.org. Needs root.
# CMake finds module imports with clang-scan-deps, which is in clang-tools.

set -euo pipefail

readonly key_fingerprint='6084F3CF814B57C1CF12EFD515CF4D18AF4F7421'
readonly key_file='/etc/apt/keyrings/llvm.asc'

release="$(. /etc/os-release && printf '%s' "${VERSION_CODENAME}")"
readonly release

mkdir -p "$(dirname "${key_file}")"
curl --fail --silent --show-error --location \
  https://apt.llvm.org/llvm-snapshot.gpg.key --output "${key_file}"
if ! gpg --show-keys --with-colons "${key_file}" | grep -q "^fpr:.*:${key_fingerprint}:$"; then
  echo "The key from apt.llvm.org is not the expected one."
  exit 1
fi

echo "deb [signed-by=${key_file}] https://apt.llvm.org/${release}/ llvm-toolchain-${release}-23 main" \
  > /etc/apt/sources.list.d/llvm.list
apt-get update
apt-get install --yes --no-install-recommends \
  clang-23 clang-format-23 clang-tidy-23 clang-tools-23 libc++-23-dev libc++abi-23-dev \
  libclang-rt-23-dev lld-23 llvm-23
