import { readFileSync, watch } from "node:fs";
import path from "node:path";

// Change the operator setting on this one disposable instance without replacing
// its database, users or sessions. The server writes the setting into every page
// it sends, so an open page keeps its menus and the next load has the new ones.
const home = process.env.PAPERCLIP_HOME!;
const initial = process.env.PAPERCLIP_HIDDEN_SETTINGS!;
const regular = initial.split(",").filter(key => key !== "navigation.advanced").join(",");
watch(home, { persistent: false }, (_, file) => {
  if (file !== "sidebar-mode") return;
  const mode = readFileSync(path.join(home, file), "utf8");
  if (mode === "regular") process.env.PAPERCLIP_HIDDEN_SETTINGS = regular;
  if (mode === "short") process.env.PAPERCLIP_HIDDEN_SETTINGS = initial;
});

await import("../start-e2e-server");
