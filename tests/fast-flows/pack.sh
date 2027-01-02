#!/usr/bin/env bash
# Packs everything a machine needs to run flows: this checkout as built, the made server state and the browser. usage: pack.sh OUT.tar.zst
# Left out: Git's history, and big programs that scripted flows never start (other providers' agents, tools for building, the page's own sources: it is built).
set -euo pipefail
cd "$(dirname "$0")/../.."
P=$PWD/node_modules/.pnpm; X=()
for n in '@openai+codex@*-linux*' '@anthropic-ai+claude-agent-sdk-linux*' 'opencode-linux*' '@github+copilot-linux*' 'onnxruntime-*' '@turbo+*' 'storybook@*' '@typescript+*' '@rolldown+*' '*-linuxmusl-*' '@cursor+sdk-linux*' 'mermaid@*' 'googleapis@*' 'lucide-react@*' 'three@*' '@types+*' '@base-ui+*' '@assistant-ui+*' 'caniuse-lite@*'; do X+=("--exclude=${P#/}/$n"); done
tar -cf - -C / "${X[@]}" --exclude="${PWD#/}/.git" --exclude="${PWD#/}/tests/fast-flows/.e2e" --exclude="${PWD#/}/*.map" --exclude="${PWD#/}/*.d.[cm]ts" --exclude="${PWD#/}/*.d.ts" --exclude='chromium-*' "${PWD#/}" "${STATE#/}" "${PLAYWRIGHT_BROWSERS_PATH#/}" | zstd -q -T0 -3 -f -o "$1"
