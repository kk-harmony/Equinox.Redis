#!/bin/bash
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
REDIS_PORT="${REDIS_PORT:-6380}"
export REDIS_PORT
"$ROOT/scripts/setup-redis-sentinel.sh"
cd "$ROOT"
REDIS_PORT="$REDIS_PORT" dotnet test tests/Equinox.Redis.Tests/Equinox.Redis.Tests.csproj --filter "Category=Sentinel" --no-restore 2>/dev/null || \
  REDIS_PORT="$REDIS_PORT" dotnet test tests/Equinox.Redis.Tests/Equinox.Redis.Tests.csproj --filter "Category=Sentinel"
