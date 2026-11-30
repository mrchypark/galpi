#!/bin/sh

# Docker-compatible engines encode an empty port-binding map as null or {}.
rhiza_assert_no_published_ports() {
  case "${2-}" in
    false|null) ;;
    *) printf 'unexpected publish-all-ports setting: %s\n' "${2-}" >&2; return 1 ;;
  esac
  case "${1-}" in
    null|'{}') return 0 ;;
  esac
  printf 'unexpected published ports: %s\n' "${1-}" >&2
  return 1
}
