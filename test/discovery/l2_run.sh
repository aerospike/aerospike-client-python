#!/usr/bin/env bash
#
# The Python client's own L2 tests, for the l2-proxy harness in aerospike-client-conformance
# (l2-proxy/README.md there), run by test/discovery/l5-aws.manifest as L2_RUN once per profile in a
# container on the client network with the topology's values file as its environment. Runs the
# profile's tests with the venv L5_BUILD wrote, so it needs no network.

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
profile="${L2_PROFILE:?L2_PROFILE is required}"

if [ "${DISCOVERY_ASAN:-0}" = 1 ]; then
	asan_cc="${DISCOVERY_ASAN_CC:?DISCOVERY_ASAN_CC is required in ASan mode}"
	libasan_path="$("$asan_cc" --print-file-name=libasan.so)"
	if [ ! -f "$libasan_path" ]; then
		echo "ERROR: libasan from $asan_cc not found at $libasan_path" >&2
		exit 1
	fi
	export LD_PRELOAD="$libasan_path"
	export ASAN_OPTIONS="${DISCOVERY_ASAN_OPTIONS:?DISCOVERY_ASAN_OPTIONS is required in ASan mode}"
	echo "L2-RUN profile=$profile asan libasan=$libasan_path"
fi

# The harness's own row checks how the server starts; no Python test runs a client there.
if [ "$profile" = unresolved-access ]; then
	echo "L2-RUN profile=$profile no Python tests"
	exit 0
fi

DISCOVERY_FAIL_ON_SKIP=1 PYTHONDONTWRITEBYTECODE=1 \
	.l5-venv/bin/python -m pytest test/discovery/test_l2_*.py -p no:cacheprovider -rA
