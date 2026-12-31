// Builds the board with the list in PAPERCLIP_E2E_CHARACTER_LIST into a folder of the flow's own, then serves it with
// `vite preview`, which passes /api on to the flow's server. server/ui-dist and the checkout stay as they are.
// Usage: node page.mjs <out folder> <port> <server port>
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const [outDir, port, serverPort] = process.argv.slice(2);
const root = fileURLToPath(new URL("../../../ui/", import.meta.url));
const file = fileURLToPath(new URL("../../../packages/shared/src/character-sets.ts", import.meta.url));
const list = process.env.PAPERCLIP_E2E_CHARACTER_LIST;
if (!list) throw new Error("PAPERCLIP_E2E_CHARACTER_LIST is not set");

const { build, preview } = await import(pathToFileURL(createRequire(path.join(root, "package.json")).resolve("vite")).href);
let replaced = false;
await build({
  root, configFile: path.join(root, "vite.config.ts"), logLevel: "warn",
  build: { outDir, emptyOutDir: true },
  plugins: [{
    name: "character-list-in-use",
    load(id) {
      if (path.resolve(id.split("?")[0]) !== file) return null;
      replaced = true;
      return `export const PACK_CHARACTER_SETS = ${list};`;
    },
  }],
});
if (!replaced) throw new Error("The page was built without the list: nothing loaded character-sets.ts");
const server = await preview({
  root, configFile: path.join(root, "vite.config.ts"), logLevel: "warn",
  build: { outDir },
  preview: { host: "127.0.0.1", port: Number(port), strictPort: true, proxy: { "/api": { target: `http://127.0.0.1:${serverPort}` } } },
});
process.on("SIGTERM", () => { void server.close().then(() => process.exit(0)); });
console.log("page ready");
