#!/usr/bin/env bash
set -euo pipefail

container_name="floci"
image="floci/floci:latest"

if ! command -v docker >/dev/null 2>&1; then
  echo "Docker CLI not found. Install OrbStack or Docker Desktop, then retry." >&2
  exit 1
fi
if ! docker info >/dev/null 2>&1; then
  echo "Docker engine is not available. Start OrbStack or Docker Desktop first." >&2
  exit 1
fi

if docker container inspect "$container_name" >/dev/null 2>&1; then
  state="$(docker inspect -f '{{.State.Status}}' "$container_name")"
  if [[ "$state" != "running" ]]; then
    docker start "$container_name" >/dev/null
  fi
else
  echo "No existing '$container_name' container; creating a fresh Floci container."
  docker run -d \
    --name "$container_name" \
    --restart unless-stopped \
    -p 127.0.0.1:4566:4566 \
    -v bankstream-floci-data:/app/data \
    -v /var/run/docker.sock:/var/run/docker.sock \
    "$image" >/dev/null
fi

# This UI container is part of the user's existing Floci installation.
if docker container inspect floci-aws-ui >/dev/null 2>&1; then
  ui_state="$(docker inspect -f '{{.State.Status}}' floci-aws-ui)"
  if [[ "$ui_state" != "running" ]]; then
    docker start floci-aws-ui >/dev/null
  fi
fi

echo "Waiting for Floci health endpoint..."
for attempt in $(seq 1 60); do
  if curl --silent --fail http://127.0.0.1:4566/_floci/health >/dev/null; then
    echo "Floci is ready: http://127.0.0.1:4566"
    if docker container inspect floci-aws-ui >/dev/null 2>&1; then
      echo "Floci Explorer: http://localhost:4500/cloud-explorer/aws/registry"
    else
      echo "Floci Explorer UI container was not found; the AWS-compatible API is ready."
    fi
    exit 0
  fi
  sleep 2
done

echo "Floci did not become healthy. Check logs with: docker logs $container_name" >&2
exit 1
