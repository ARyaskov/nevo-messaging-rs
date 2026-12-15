#!/usr/bin/env bash
set -euo pipefail

# GitHub service containers cannot pass the JetStream command-line flags.
image="nats:2.15.3@sha256:6d7d130826bfe0aab94096ad635de3475b963b128e0a5788ba84fe9f76c51961"
docker run -d --name nats -p 127.0.0.1:4222:4222 -p 127.0.0.1:8222:8222 "$image" -js -m 8222
for ((attempt = 0; attempt < 30; attempt++)); do
  if curl -fsS --max-time 2 "http://127.0.0.1:8222/healthz?js-enabled-only=true"; then
    exit 0
  fi
  sleep 1
done
docker logs nats
exit 1
