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

# Docker lists exposed but unpublished ports with null bindings. The inspect
# template supplies only actual host bindings to this check.
rhiza_assert_no_actual_published_ports() {
  if [ -n "${1-}" ]; then
    printf 'unexpected actual published ports: %s\n' "$1" >&2
    return 1
  fi
}
