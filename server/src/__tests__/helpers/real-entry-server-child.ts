// A child process that starts the server through its real entry point, `startServer`, with the environment and
// configuration its parent gave it. It reports the port it listens on, and shuts the server down when asked.
// Nothing in the server is replaced.
const { startServer } = await import("../../index.js");

try {
  const server = await startServer();
  process.on("message", (message: unknown) => {
    if (message !== "shutdown") return;
    void server.shutdown().finally(() => {
      process.send?.({ kind: "stopped" });
      process.exit(0);
    });
  });
  process.send?.({ kind: "ready", port: server.listenPort });
} catch (error) {
  process.send?.({ kind: "error", error: error instanceof Error ? error.stack ?? error.message : String(error) });
  process.exitCode = 1;
}
