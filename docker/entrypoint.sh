#!/bin/sh
# Maps the image's subcommands onto the scripts in /opt/moonmq. Every branch
# execs, so the Lua process is PID 1 and receives SIGTERM and SIGHUP directly.
set -eu
cd /opt/moonmq

command="${1:-broker}"
[ "$#" -gt 0 ] && shift

case "$command" in
  broker)      exec lua5.4 main.lua "$@" ;;
  gateway)     exec lua5.4 -e "arg[0]='moonmq-gateway'" bin/gateway.lua "$@" ;;
  console)     exec lua5.4 main.lua --repl "$@" ;;
  hash)        exec lua5.4 bin/moonmq-hash.lua "$@" ;;
  healthcheck) exec lua5.4 bin/healthcheck.lua "$@" ;;
  version)     exec lua5.4 main.lua version "$@" ;;
  *)           exec "$command" "$@" ;;
esac
