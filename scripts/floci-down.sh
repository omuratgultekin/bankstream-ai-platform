#!/usr/bin/env bash
set -euo pipefail

for name in floci-aws-ui floci; do
  if docker container inspect "$name" >/dev/null 2>&1 \
    && [[ "$(docker inspect -f '{{.State.Running}}' "$name")" == "true" ]]; then
    docker stop "$name" >/dev/null
    echo "Stopped $name."
  fi
done

echo "Floci data was kept. No volumes or emulated resources were deleted."
