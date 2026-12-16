#!/usr/bin/env bash
set -euo pipefail

# GitHub service containers cannot pass the JetStream command-line flags.
image="nats:2.15.4@sha256:b0b920f86439536bfa92b67c2b89fa126ab4db2650a24ebd9e5316a04f601ac8"
docker run -d --name nats -p 127.0.0.1:4222:4222 -p 127.0.0.1:8222:8222 "$image" -js -m 8222
for ((attempt = 0; attempt < 30; attempt++)); do
  if curl -fsS --max-time 2 "http://127.0.0.1:8222/healthz?js-enabled-only=true"; then
    exit 0
  fi
  sleep 1
done
docker logs nats
exit 1
