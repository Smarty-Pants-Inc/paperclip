// Preloaded into the flow's own server (node --import): the list in PAPERCLIP_E2E_CHARACTER_LIST takes the place of
// packages/shared/src/character-sets.ts in that process. No file is written.
import { registerHooks } from "node:module";
import { fileURLToPath } from "node:url";

const file = fileURLToPath(new URL("../../../packages/shared/src/character-sets.ts", import.meta.url));
const list = process.env.PAPERCLIP_E2E_CHARACTER_LIST;
if (!list) throw new Error("PAPERCLIP_E2E_CHARACTER_LIST is not set");

registerHooks({
  load(url, context, nextLoad) {
    if (url.startsWith("file:") && fileURLToPath(url.split("?")[0]) === file) {
      return { format: "module", shortCircuit: true, source: `export const PACK_CHARACTER_SETS = ${list};` };
    }
    return nextLoad(url, context);
  },
});
