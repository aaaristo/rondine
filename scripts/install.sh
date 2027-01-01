#!/bin/sh
# Installs the `rondine` command on macOS and Linux:
#
#   curl -fsSL https://github.com/aaaristo/rondine/releases/latest/download/install.sh | sh
#
# RONDINE_VERSION=0.0.18     another version than the newest
# RONDINE_INSTALL_DIR=/path  another folder than ~/.local/bin
set -eu

fail() {
  echo "error: $*" >&2
  exit 1
}

# in a function, so that a download that breaks off runs nothing
main() {
  releases=https://github.com/aaaristo/rondine/releases
  if [ -n "${RONDINE_DOWNLOADS:-}" ]; then
    from=$RONDINE_DOWNLOADS
  elif [ -n "${RONDINE_VERSION:-}" ]; then
    from=$releases/download/v${RONDINE_VERSION#v}
  else
    from=$releases/latest/download
  fi
  to=${RONDINE_INSTALL_DIR:-$HOME/.local/bin}

  case $(uname -s) in
    Darwin) system=apple-darwin ;;
    Linux) system=unknown-linux-musl ;;
    *) fail "no ready-made program for $(uname -s). Use: cargo install rondine-cli --locked" ;;
  esac
  case $(uname -m) in
    arm64 | aarch64) cpu=aarch64 ;;
    x86_64 | amd64) cpu=x86_64 ;;
    *) fail "no ready-made program for $(uname -m). Use: cargo install rondine-cli --locked" ;;
  esac
  # a shell that runs under Rosetta says x86_64 on an Apple chip
  if [ "$system" = apple-darwin ] && [ "$(sysctl -n hw.optional.arm64 2>/dev/null || true)" = 1 ]; then cpu=aarch64; fi
  file=rondine-$cpu-$system.tar.gz

  command -v curl >/dev/null || fail "curl is missing"
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  trap 'exit 1' HUP INT TERM

  echo "downloading $from/$file"
  curl -fsSL --retry 3 -o "$tmp/$file" "$from/$file" || fail "can't download $from/$file"
  curl -fsSL --retry 3 -o "$tmp/SHA256SUMS" "$from/SHA256SUMS" || fail "can't download $from/SHA256SUMS"

  want=$(awk -v f="$file" '$2 == f || $2 == "*" f {print $1}' "$tmp/SHA256SUMS")
  if command -v sha256sum >/dev/null; then
    have=$(sha256sum "$tmp/$file")
  else
    have=$(shasum -a 256 "$tmp/$file")
  fi
  [ -n "$want" ] && [ "$want" = "${have%% *}" ] || fail "$file doesn't match its checksum"

  tar -xzf "$tmp/$file" -C "$tmp" rondine
  mkdir -p "$to"
  # next to the old one first, then in its place: the old one may be running
  mv "$tmp/rondine" "$to/.rondine-new"
  chmod 755 "$to/.rondine-new"
  mv -f "$to/.rondine-new" "$to/rondine"
  echo "installed $("$to/rondine" --version) in $to"

  case ":$PATH:" in
    *":$to:"*) ;;
    *) echo "$to isn't in your PATH yet. Add this line to your shell's profile: export PATH=\"$to:\$PATH\"" ;;
  esac
  command -v cargo >/dev/null || echo "Rondine also needs Rust 1.94.1 or newer to build your apps: https://rustup.rs"
}

main
