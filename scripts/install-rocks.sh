#!/usr/bin/env bash
# Installs MoonMQ's Lua dependencies for Lua 5.4. Used by `make deps`, CI and
# the Dockerfile, so all three run the same versions.
#
#   install-rocks.sh [--dev] [--console] [luarocks options, e.g. --tree DIR]
#
#   --dev      busted and luacheck (tests and lint)
#   --console  line editing for the MQL console, which works without it
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

extra=()
options=()
while [ "$#" -gt 0 ]; do
  case "$1" in
    --dev)     extra+=("busted 2.3.0-1" "luacheck 1.2.0-1") ;;
    --console) extra+=("sirocco 0.0.1-5" "hump 0.4-2" "lpeg 1.1.0-2" "argparse 0.7.2-1" "compat53 0.15.1-1") ;;
    *)         options+=("$1") ;;
  esac
  shift
done

launcher="${LUAROCKS:-$(command -v luarocks || true)}"
if [ -z "$launcher" ]; then
  echo "install-rocks.sh: luarocks not found" >&2
  exit 1
fi

# Debian's launcher runs LuaRocks itself under Lua 5.1. Rocks that ship their
# own build backend (luaposix needs luarocks-build-luke) install it for 5.4
# and then cannot be loaded, so run LuaRocks under the Lua it installs for.
rocks=("$launcher")
if head -c 64 "$launcher" | grep -q 'lua-any'; then
  rocks=("${LUA:-lua5.4}" "$launcher")
  export LUA_PATH="${LUA_PATH:-};;/usr/share/lua/5.1/?.lua;/usr/share/lua/5.1/?/init.lua"
fi

# With --tree the backend lands in a directory lua5.4 does not search.
for ((i = 0; i < ${#options[@]}; i++)); do
  if [ "${options[$i]}" = "--tree" ]; then
    tree="${options[$((i + 1))]}"
    export LUA_PATH="$tree/share/lua/5.4/?.lua;$tree/share/lua/5.4/?/init.lua;${LUA_PATH:-;;}"
    export LUA_CPATH="$tree/lib/lua/5.4/?.so;${LUA_CPATH:-;;}"
  fi
done

install() { "${rocks[@]}" --lua-version 5.4 ${options[@]+"${options[@]}"} install "$@"; }

cd "$root"
install --only-deps moonmq-scm-1.rockspec
for rock in ${extra[@]+"${extra[@]}"}; do
  # shellcheck disable=SC2086 # "name version" is two arguments
  install $rock
done
