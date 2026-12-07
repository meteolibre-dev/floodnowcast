#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/backend"
exec go run .
