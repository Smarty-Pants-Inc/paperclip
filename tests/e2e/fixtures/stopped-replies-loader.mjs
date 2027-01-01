import { registerHooks } from "node:module";
import { fileURLToPath } from "node:url";

// A local Pi launch normally has no command (the sandbox supplies one). Pin only
// that external executable in the throwaway server, never a real provider pack.
if (process.env.NODE_ENV !== "test") throw new Error("Test server only");
const command = fileURLToPath(new URL("./stopped-replies-pi.mjs", import.meta.url));
registerHooks({
  load(url, context, nextLoad) {
    const loaded = nextLoad(url, context);
    if (!/\/paperclip-runner\/(src|dist)\/live\/runner-provider-launch\.(js|ts)$/.test(url)) return loaded;
    const source = loaded.source.toString();
    const pinned = source.replace(/input\.piProxyPath\s*\?\?\s*""/, JSON.stringify(command));
    if (source === pinned) throw new Error("No local Pi command slot");
    return { ...loaded, source: pinned };
  },
});
