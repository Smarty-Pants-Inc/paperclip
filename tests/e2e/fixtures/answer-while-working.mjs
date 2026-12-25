// Post the ordinary chat fixture's reply, then keep this turn open while the browser
// answers the question and reloads. Subsequent runs find the release already written.
import "./agent-chat.mjs";
import { existsSync, watch } from "node:fs";
import { dirname } from "node:path";

const release = process.argv[2];
if (!existsSync(release)) await new Promise((resolve, reject) => {
  const watcher = watch(dirname(release), check);
  watcher.on("error", reject);
  function check() {
    if (!existsSync(release)) return;
    watcher.close();
    resolve();
  }
  check();
});
