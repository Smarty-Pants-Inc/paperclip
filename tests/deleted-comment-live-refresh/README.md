# Deleted comment live refresh (fork-only)

Two signed-in people share one task. One deletes their own comment while the
other has the task open. The comment must leave the open page within 5 s with
no reload, while a live comment stays.

Start a throwaway authenticated server, then run the suite from the repository root:

```sh
export PORT=3105 PAPERCLIP_HOME=$(mktemp -d) PAPERCLIP_INSTANCE_ID=deleted-comment
export PAPERCLIP_DEPLOYMENT_MODE=authenticated PAPERCLIP_DEPLOYMENT_EXPOSURE=private
export PAPERCLIP_E2E_CONFIG_PATH=$PAPERCLIP_HOME/instances/$PAPERCLIP_INSTANCE_ID/config.json PAPERCLIP_E2E_DATA_DIR=$PAPERCLIP_HOME
# Signing secrets must be at least 32 characters each.
export PAPERCLIP_AGENT_JWT_SECRET=... PAPERCLIP_DECISION_SIGNING_SECRET=... PAPERCLIP_TOOL_ACTION_SIGNING_SECRET=...
PAPERCLIP_E2E_BUILD_UI=1 node cli/node_modules/tsx/dist/cli.mjs tests/e2e/start-e2e-server.ts &
npx playwright test --config tests/deleted-comment-live-refresh/playwright.config.ts
```

Each run needs a fresh server: the test claims the instance through its bootstrap invite.
