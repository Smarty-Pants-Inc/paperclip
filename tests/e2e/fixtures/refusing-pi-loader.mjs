// Pi runs from the pack of a sandbox, so a local server has no program for it. Pin only this acceptance server's Pi program to its
// deterministic protocol fixture (refusing-pi.mjs), as composer-stop-codex-loader.mjs does it for Codex.
import { accessSync, constants } from "node:fs";
import { registerHooks } from "node:module";
import { isAbsolute } from "node:path";

const command = process.env.PAPERCLIP_REFUSING_PI_COMMAND;
if (process.env.NODE_ENV !== "test" || !command || !isAbsolute(command)) {
  throw new Error("The refusing Pi requires an absolute fixture command in NODE_ENV=test");
}
accessSync(command, constants.X_OK);
registerHooks({
  load(url, context, nextLoad) {
    const loaded = nextLoad(url, context);
    if (!/\/packages\/paperclip-runner\/(src|dist)\/live\/runner-provider-launch\.(js|ts)$/.test(url)) return loaded;
    const source = String(loaded.source), pinned = source.replace("input.piProxyPath", JSON.stringify(command));
    if (pinned === source) throw new Error("The Runner no longer takes Pi's program from piProxyPath");
    return { ...loaded, source: pinned };
  },
});
