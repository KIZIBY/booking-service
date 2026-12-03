#!/bin/sh
# Перезапускает процесс после падения (в том числе от точек хаоса).
trap 'kill -TERM "$child" 2>/dev/null; exit 0' TERM INT
while true; do
  "/app/$1" --config "/app/configs/$2.yaml" &
  child=$!
  wait "$child"
  echo "run.sh: $1 exited with $?, restarting" >&2
  sleep 0.3
done
