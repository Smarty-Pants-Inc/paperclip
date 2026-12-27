import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import type { Plugin } from "vite";

/** What our page imports the finished editor as, and the address of its stylesheet. */
const NAME = "smarts-editor", STYLES = "smarts-editor/css";

/**
 * Puts the finished editor (ui/smarts-editor) beside the app's own files,
 * byte for byte. A build leaves its import as an address under /assets, so the
 * editor is neither parsed nor bundled again. The dev server reads the
 * unpacked files instead.
 *
 * The folder is named after the archive's sha256, so an update never puts new
 * bytes under a published name; a server that shares its assets refuses to
 * start on that. The sha256 is kept in ui/src because CI builds the UI again
 * only when something it watches changes. Licences go beside /assets.
 */
export function smartsEditor(root = path.resolve(import.meta.dirname, "../..")): Plugin {
  const archive = path.join(root, "smarts-editor/smarts-editor.tar.gz");
  const expected = fs.readFileSync(path.join(root, "src/features/smarts/smarts-editor.sha256"), "utf8").trim();
  if (!/^[0-9a-f]{64}$/.test(expected)) throw new Error("smarts-editor.sha256 is not a sha256");
  const folder = `smarts-editor-${expected.slice(0, 12)}`;
  const unpacked = path.join(root, "node_modules/.cache", folder);
  let serving = false;

  const unpack = () => {
    if (fs.existsSync(unpacked)) return;
    const bytes = fs.readFileSync(archive);
    const actual = createHash("sha256").update(bytes).digest("hex");
    if (actual !== expected) throw new Error(`${archive} has the sha256 ${actual}, not ${expected}`);
    fs.mkdirSync(path.dirname(unpacked), { recursive: true });
    const partial = fs.mkdtempSync(`${unpacked}-`);
    execFileSync("tar", ["-xzf", "-", "-C", partial], { input: bytes });
    // Two builds at once: the first one's folder stays.
    try { fs.renameSync(partial, unpacked); }
    catch (error) {
      fs.rmSync(partial, { recursive: true, force: true });
      if (!fs.existsSync(unpacked)) throw error;
    }
  };

  return {
    name: "paperclip:smarts-editor",
    enforce: "pre",
    configResolved(config) { serving = config.command === "serve"; },
    resolveId(id) {
      if (id === STYLES) return `\0${STYLES}`;
      if (id !== NAME) return null;
      if (!serving) return { id: `/assets/${folder}/editor.js`, external: "absolute" };
      unpack();
      return path.join(unpacked, "editor.js");
    },
    load(id) {
      if (id !== `\0${STYLES}`) return null;
      if (serving) unpack();
      return `export default ${JSON.stringify(serving ? `/@fs${path.join(unpacked, "editor.css")}` : `/assets/${folder}/editor.css`)};`;
    },
    generateBundle() {
      unpack();
      this.emitFile({ type: "asset", fileName: "smarts-editor/third-party-licenses.txt", source: fs.readFileSync(path.join(root, "smarts-editor/third-party-licenses.txt")) });
      for (const entry of fs.readdirSync(unpacked, { recursive: true, withFileTypes: true })) {
        if (!entry.isFile()) continue;
        const file = path.join(entry.parentPath, entry.name);
        const name = path.relative(unpacked, file).split(path.sep).join("/");
        this.emitFile({ type: "asset", fileName: name.startsWith("licenses/") ? `smarts-editor/${name}` : `assets/${folder}/${name}`, source: fs.readFileSync(file) });
      }
    },
  };
}
