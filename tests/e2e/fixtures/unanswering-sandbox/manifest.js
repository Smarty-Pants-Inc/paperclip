// A made-up company that rents out computers. It doesn't say that a computer has stopped until the file named in the environment is there.
export default {
  id: "e2e.unanswering-sandbox", apiVersion: 1, version: "1.0.0", displayName: "Unanswering computers", author: "E2E",
  description: "Rents out computers and can keep quiet about a stop.", categories: ["automation"],
  capabilities: ["environment.drivers.register"], entrypoints: { worker: "./worker.js" },
  environmentDrivers: [{
    driverKey: "unanswering", kind: "sandbox_provider", displayName: "Unanswering computers", description: "For a browser test.",
    configSchema: { type: "object", properties: { answersOnce: { type: "string" } }, required: ["answersOnce"] },
  }],
};
