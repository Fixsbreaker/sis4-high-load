#!/usr/bin/env bash
# Cross-compiles the three binaries for the kind nodes and loads the image into the cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
ARCH=$(docker version --format '{{.Server.Arch}}')
mkdir -p bin/linux
for c in server worker loadtest; do
  CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -trimpath -ldflags='-s -w' -o bin/linux/$c ./cmd/$c
done
# --provenance=false: a single-platform image; kind cannot import attestation manifests.
docker build -q --provenance=false -t polls-sis4:dev . >/dev/null
docker save polls-sis4:dev -o bin/image.tar
kind load image-archive --name polls bin/image.tar >/dev/null
echo "image polls-sis4:dev loaded ($ARCH)"
