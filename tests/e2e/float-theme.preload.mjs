// For a journey's own server with the Float look on: the server marks only a page that lists UI themes, and the built
// page lists none, so one is added in memory when this server reads it, as start-e2e-server.ts does. The build is left
// as it is.
import fs from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import path from "node:path";

const index = path.resolve("server/ui-dist/index.html");
fs.readFileSync = new Proxy(fs.readFileSync, {
  apply(read, receiver, args) {
    const page = Reflect.apply(read, receiver, args);
    if (args[0] !== index || typeof page !== "string") return page;
    return page.replace("<head>", '<head>\n    <meta name="paperclip-ui-themes" content="plain:Plain" />');
  },
});
syncBuiltinESMExports();
