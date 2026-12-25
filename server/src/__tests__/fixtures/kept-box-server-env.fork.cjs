// Loaded with --require in a maintenance test server. The harness gives its child a fixed environment, so the few
// variables that a Runner in a kept box needs (the server's wss address and its CA) come from a file that the test wrote
// for this server: its name is the process ID of the test that forked it. The server's own children (plugin workers)
// load this file too and find no such file; they are given what they need by the server.
const { existsSync, readFileSync } = require("node:fs");
const { tmpdir } = require("node:os");
const path = require("node:path");
const file = path.join(tmpdir(), `kept-box-server-env-${process.ppid}.json`);
if (existsSync(file)) Object.assign(process.env, JSON.parse(readFileSync(file, "utf8")));
