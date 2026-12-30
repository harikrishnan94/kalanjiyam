#!/usr/bin/env bash
# Installs what the model workflow needs: CMake, Ninja, Node.js, and Java 21. Uses
# Homebrew on macOS, and apt on Ubuntu and Debian. The workflow installs Quint.
set -euo pipefail

has_cmake() {
  local version
  version="$(cmake --version 2>/dev/null | awk 'NR == 1 { print $3 }')"
  [[ -n "${version}" && "$(printf '4.5\n%s\n' "${version}" | sort -V | head -n 1)" == 4.5 ]]
}

install_with_apt() {
  local as_root=()
  if [[ "${EUID}" -ne 0 ]]; then
    as_root=(sudo)
  fi
  local packages=(ninja-build openjdk-21-jre-headless)
  # Node.js from another source brings its own npm, which conflicts with Ubuntu's.
  command -v npm >/dev/null || packages+=(nodejs npm)
  # apt has no CMake that is new enough.
  has_cmake || command -v pipx >/dev/null || packages+=(pipx)

  "${as_root[@]}" apt-get update
  "${as_root[@]}" apt-get install --yes --no-install-recommends "${packages[@]}"

  if ! has_cmake; then
    pipx install --force cmake==4.5.2
    hash -r
    has_cmake || echo "Run \"pipx ensurepath\" and open a new terminal, so that it finds CMake."
  fi
}

case "$(uname)" in
  Darwin) NONINTERACTIVE=1 HOMEBREW_NO_ASK=1 brew install cmake ninja node openjdk@21 ;;
  Linux) install_with_apt ;;
  *)
    echo "Only macOS and Linux are supported." >&2
    exit 1
    ;;
esac

echo "Done. Now run: cmake --workflow model"
