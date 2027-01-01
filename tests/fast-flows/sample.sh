#!/usr/bin/env bash
# Timing deciles in times.json, one example per decile. Fresh server and browser contexts for every round.
set -euo pipefail
export E2E_TELEMETRY_DISABLED=1 DO_NOT_TRACK=1
cd "$(dirname "$0")"
out=$1
node run.ts make "$out/state" --workers 2 --only "^(page: goals \| operator \| computer$|^plug-in: its page \| viewer \| phone$|^goal: add one \| operator \| phone$|^project: open it and see its task \| owner \| phone$|^settings: rename the company \| owner \| phone$|^task list: a filter \| owner \| phone$|^search window: find by a word \| operator \| computer$|^agent: look at each page \| viewer \| computer$|^task: add a subtask \| operator \| phone$|^chat: answer the agent's question \| owner \| computer)$"
run=$(node -p "require('$out/state/plan.json').run")
for round in control first second changes; do
  cp -a "$out/state" "$out/$round-state"
  ACTION_SAMPLE=$([[ $round == control ]] || echo "$round") node run.ts share "$out/$round-state" "$out/$round" --run "$run" --tag "$round" --measure
  node run.ts sum "$out/state/plan.json" "$out/$round" --run "$run"
done
node sample.mjs "$out"
