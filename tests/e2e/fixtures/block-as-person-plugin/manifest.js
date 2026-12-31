export default {
  id: "e2e.block-as-person", apiVersion: 1, version: "0.0.1", displayName: "Block as a person", author: "e2e",
  description: "Blocks a task in the name of a person", categories: ["automation"],
  capabilities: ["issues.read", "issues.update"], entrypoints: { worker: "./worker.js" },
};
