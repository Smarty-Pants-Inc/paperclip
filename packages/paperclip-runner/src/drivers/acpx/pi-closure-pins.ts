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
  "darwin-arm64": "9dfbbde821c06e2bff9c2d20677c0a46880f3d1df2cea949dcccf047fe1e4dce",
  "darwin-x64": "f916a30152e667509437571ce4a3473ab0b0d3570fda49b142bedf181a489455",
  "linux-x64": "0ecf7937b4637e5d4a262d5f904a76bef48fa20ddacd21674ca0099b96ad040a",
});
