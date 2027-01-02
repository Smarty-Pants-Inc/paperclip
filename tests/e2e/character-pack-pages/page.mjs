// Builds the board with the made-up pack into a folder of the flow's own, then serves it with `vite preview`, which
// passes /api and its live events on to the flow's server. server/ui-dist and the checkout stay as they are.
// Usage: node page.mjs <out folder> <port> <server port>
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const [outDir, port, serverPort] = process.argv.slice(2);
const root = fileURLToPath(new URL("../../../ui/", import.meta.url));
const list = process.env.PAPERCLIP_E2E_CHARACTER_LIST;
if (!list) throw new Error("PAPERCLIP_E2E_CHARACTER_LIST is not set");
const swaps = new Map([
  [fileURLToPath(new URL("../../../packages/shared/src/character-sets.ts", import.meta.url)), `export const PACK_CHARACTER_SETS = ${list};`],
  [path.join(root, "src/lib/character-pack.ts"), readFileSync(new URL("./made-up-pack.js", import.meta.url), "utf8")],
]);

const { build, preview } = await import(pathToFileURL(createRequire(path.join(root, "package.json")).resolve("vite")).href);
const swapped = new Set();
await build({
  root, configFile: path.join(root, "vite.config.ts"), logLevel: "warn",
  build: { outDir, emptyOutDir: true },
  plugins: [{
    name: "made-up-character-pack",
    load(id) {
      const file = path.resolve(id.split("?")[0]);
      if (!swaps.has(file)) return null;
      swapped.add(file);
      return swaps.get(file);
    },
  }],
});
if (swapped.size !== swaps.size) throw new Error("The page was built without the made-up pack");
const server = await preview({
  root, configFile: path.join(root, "vite.config.ts"), logLevel: "warn",
  build: { outDir },
  preview: { host: "127.0.0.1", port: Number(port), strictPort: true, proxy: { "/api": { target: `http://127.0.0.1:${serverPort}`, ws: true } } },
});
process.on("SIGTERM", () => { void server.close().then(() => process.exit(0)); });
