import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

const workflow = name => readFileSync(new URL(`../../.github/workflows/${name}.yml`, import.meta.url), "utf8");

// The upstream cases stop at the fork's image name and Node test wrapper.
// Exercise the rest of both contracts against the actual workflow files.
test("preview builds and uploads the same archive without publication access", () => {
  const docker = workflow("docker");
  const build = docker.split("  build-and-push:\n")[1].split("\n  merge-and-push:")[0];
  const image = build.includes("outputs: type=image,name=${{ env.IMAGE_NAME }},")
    ? "${{ env.IMAGE_NAME }}" : "ghcr.io/${{ github.repository }}";
  assert.ok(build.includes(`outputs: type=image,name=${image},push-by-digest=true,name-canonical=true,push=true`));
  assert.ok(build.includes(`cache-to: type=registry,ref=${image}:buildcache-` + "${{ matrix.arch }},mode=max"));
  assert.doesNotMatch(docker.split("  merge-and-push:\n")[1], /buildkitd-config-inline/);

  const release = workflow("release");
  const preview = release.split("  image_preview:\n")[1].split("\n  publish_image_preview:")[0];
  assert.match(preview, /permissions:\n\s+contents: read\n\s+steps:/);
  assert.match(preview, /platforms: linux\/amd64\n\s+push: false/);
  assert.doesNotMatch(preview, /docker\/login-action|secrets\.|packages: write|id-token: write/);
  const steps = preview.split(/\n(?=      - )/);
  const builder = steps.find(step => step.includes("uses: docker/build-push-action@"));
  const upload = steps.find(step => step.includes("uses: actions/upload-artifact@"));
  const archive = "${{ runner.temp }}/preview-image.tar";
  assert.equal(builder?.match(/^ +outputs: type=docker,dest=(.+)$/m)?.[1], archive);
  assert.equal(upload?.match(/^ +path: (.+)$/m)?.[1], archive);
  assert.match(release, /publish_image_preview:\n[\s\S]*?needs: \[plan_preview, image_preview\]/);
});

test("source proof requires the verified commit and stays independent of image publication", () => {
  const readiness = workflow("cloud-readiness");
  const proof = readiness.split("  source_verified:\n")[1];
  assert.match(proof, /run: node (?:scripts\/ci-profile\/node-test\.mjs|--test) scripts\/cloud-source-verification\.test\.mjs$/m);
  assert.match(proof, /SOURCE_SHA: \$\{\{ github\.sha \}\}/);
  assert.doesNotMatch(proof, /always\(\)|continue-on-error|needs:.*(?:image|artifacts)/);
  assert.doesNotMatch(readiness, /^  (?:image|artifacts|ready):/m);
});
