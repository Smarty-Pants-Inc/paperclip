export default {
  id: "test.local-sandbox", apiVersion: 1, version: "1.0.0", displayName: "Local sandbox",
  description: "Runs a sandbox's commands on this machine", author: "Paperclip", categories: ["automation"],
  capabilities: ["environment.drivers.register"], entrypoints: { worker: "worker.mjs" },
  environmentDrivers: [{ driverKey: "local-sandbox", kind: "sandbox_provider", displayName: "Local sandbox", configSchema: { type: "object" },
    sandboxCapabilities: { duplexCommandStream: true } }],
};
