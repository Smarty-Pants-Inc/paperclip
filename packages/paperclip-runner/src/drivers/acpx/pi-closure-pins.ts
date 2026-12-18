/**
 * Candidate closure pins from the isolated npm lock and official Node 24.21.0.
 * The non-Node graph is identical across targets, including platform resources.
 * The Pi snapshot lock has no os/cpu-specific packages, so the darwin pins are the
 * linux-x64 closure with each target's pinned Node executable (method checked
 * by reproducing all three Pi 1.0.0 pins).
 * Native platform execution and paid qualification remain separately required.
 * Changing any package, helper, extension or bootstrap requires regenerating all
 * three pins. Never accept a digest supplied only by an installed manifest.
 */
export const PI_DISTRIBUTION_CLOSURE_SHA256 = Object.freeze({
  "darwin-arm64": "6fbddc869b9ae74a1b98673ee6b423aa1f257f98c3a25286906c6165a858e7ad",
  "darwin-x64": "f3485e884c032206a0e0ddb450ed0c6809930c5521decbdc56eb764619efce21",
  "linux-x64": "7b52674f75869abea2d2fdc236c4dd5d0748f9caa56a80f7434b9ac003419319",
});
