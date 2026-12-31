// Opt in inside this test process only, before loading the server.
process.env.PAPERCLIP_GITHUB_REVIEW_CHECK_SCAN_LEASE = "true";
await import("./server-child.js");
