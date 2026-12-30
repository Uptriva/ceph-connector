#!/bin/sh
set -e

if [ "$1" = "-config" ] || [ "${1#-}" != "$1" ]; then
  exec /dist/ceph-connector "$@"
fi

exec "$@"
