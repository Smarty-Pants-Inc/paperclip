export default {
  id: "paperclip.no-computer-test-provider",
  apiVersion: 1,
  version: "1.0.0",
  displayName: "No computer test provider",
  description: "Test only: runs commands in a local temporary folder, and refuses to start one while its hold file exists.",
  author: "Paperclip",
  categories: ["automation"],
  capabilities: ["environment.drivers.register"],
  entrypoints: { worker: "./worker.js" },
  environmentDrivers: [{
    driverKey: "no-computer",
    kind: "sandbox_provider",
    displayName: "No computer (test)",
    configSchema: { type: "object", properties: { holdFile: { type: "string" } } },
  }],
};
