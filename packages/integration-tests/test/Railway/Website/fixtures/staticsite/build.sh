#!/bin/bash
# Copy src/ to dist/.
set -euo pipefail
rm -rf dist
mkdir -p dist
cp -R src/. dist/
