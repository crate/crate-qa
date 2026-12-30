#!/usr/bin/env bash
set -Eeuo pipefail

cr8 run-crate "${CRATE_NIGHTLY:-latest-nightly}" \
  -- @cargo run {node.addresses.psql.port}
