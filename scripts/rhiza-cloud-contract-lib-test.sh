#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
. ./scripts/rhiza-cloud-contract-lib.sh

rhiza_assert_no_published_ports null false
rhiza_assert_no_published_ports '{}' false
rhiza_assert_no_actual_published_ports ''
if rhiza_assert_no_published_ports '{"4566/tcp":[{"HostPort":"4566"}]}' false 2>/dev/null; then
  echo 'accepted configured host port' >&2
  exit 1
fi
if rhiza_assert_no_published_ports '{}' true 2>/dev/null; then
  echo 'accepted publish-all-ports' >&2
  exit 1
fi
if rhiza_assert_no_actual_published_ports '4566/tcp=127.0.0.1:4566' 2>/dev/null; then
  echo 'accepted actual host port' >&2
  exit 1
fi
