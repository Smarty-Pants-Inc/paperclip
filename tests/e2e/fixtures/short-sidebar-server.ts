import { readFileSync } from "node:fs";
import path from "node:path";

// Change the operator setting on this one disposable instance without replacing
// its database, users or sessions. The server writes the setting into every page
// it sends, so an open page keeps its menus and the next load has the new ones.
const home = process.env.PAPERCLIP_HOME!;
const initial = process.env.PAPERCLIP_HIDDEN_SETTINGS!;
const regular = initial.split(",").filter(key => key !== "navigation.advanced").join(",");
// Read the file itself: change events of a folder can get lost, on a network disk for one.
setInterval(() => {
  let mode = "";
  try { mode = readFileSync(path.join(home, "sidebar-mode"), "utf8"); } catch { /* Nobody has chosen yet. */ }
  if (mode === "regular") process.env.PAPERCLIP_HIDDEN_SETTINGS = regular;
  if (mode === "short") process.env.PAPERCLIP_HIDDEN_SETTINGS = initial;
}, 100).unref();

await import("../start-e2e-server");
