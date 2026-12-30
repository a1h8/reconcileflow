#!/usr/bin/env bash
# wait (at most 170 s) until the number of .status files in $1 differs from $2; print it
n() { ls "$1"/*.wap5.status 2>/dev/null | wc -l; }
end=$((SECONDS+170)); while [ "$(n "$1")" -eq "$2" ] && [ $SECONDS -lt $end ]; do sleep 10; done; n "$1"
