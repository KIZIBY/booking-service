#!/bin/sh
# Собирает один бинарник в контейнере с userver, без полной сборки образа.
#   ./scripts/build.sh events_service
# Каталог сборки лежит в docker volume и переживает перезапуски, поэтому
# повторная сборка компилирует только изменённые файлы.
set -e
target=${1:?usage: scripts/build.sh <target>}
cd "$(dirname "$0")/.."
docker run --rm -v "$PWD":/src:ro -v "ticketing-build-$target":/build booking-userver:3.3 bash -c "
  cmake -S /src -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS_RELEASE=\"-O1 -DNDEBUG\" > /dev/null || exit 1
  cmake --build /build --target $target > /build/log.txt 2>&1; rc=\$?
  grep -E ' error|error:|FAILED|undefined reference' -A4 /build/log.txt | head -120
  echo \"build $target: exit \$rc\"
  exit \$rc"
