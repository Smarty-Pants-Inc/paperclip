import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const workflow = readFileSync(new URL("../../workflows/docker-fix-line.yml", import.meta.url), "utf8");

function jobSteps() {
  const job = workflow.split("\n  build-and-push:\n")[1];
  assert.ok(job, "missing build-and-push job");
  return job.split(/\n(?=      - )/).filter((item) => item.startsWith("      - "));
}

test("fix-line exports the native Runner cache without delaying the image push", () => {
  const steps = jobSteps();
  const find = (name) => {
    const index = steps.findIndex((item) => item.startsWith(`      - name: ${name}\n`));
    assert.ok(index >= 0, `missing step: ${name}`);
    return index;
  };
  const native = find("Export native Runner cache");
  const push = find("Build and push");
  const verify = find("Verify and report published image");
  assert.ok(native < push && push < verify);

  const exportStep = steps[native];
  assert.match(exportStep, /^        background: true$/m, "the native export must not block the production build");
  assert.match(exportStep, /^        continue-on-error: true$/m);
  assert.match(exportStep, /^        if: steps\.native\.outputs\.export == 'true'$/m);
  assert.match(exportStep, /^          target: runner-artifacts-runnerd$/m);
  assert.match(exportStep, /^          outputs: type=cacheonly$/m);
  assert.match(exportStep, /^          cache-to: type=registry,ref=\$\{\{ vars\.FIX_LINE_ECR_REGISTRY \}\}\/paperclip-v2:buildcache-runnerd,/m);
  assert.match(exportStep, /^          builder: &build-instance \$\{\{ steps\.builder\.outputs\.name \}\}$/m);
  assert.match(exportStep, /^          cache-from: &cache-import \|\n.*:buildcache-runnerd\n.*:buildcache\n/m);

  // Publication and its digest check stay in the foreground on the same builder.
  for (const index of [push, verify]) {
    assert.doesNotMatch(steps[index], /^        background:/m);
  }
  assert.match(steps[push], /^          builder: \*build-instance$/m);
  assert.match(steps[push], /^          cache-from: \*cache-import$/m);
  assert.match(steps[push], /^          push: true$/m);

  // Nothing between the export and the digest check waits for, or cancels, a background step.
  for (const step of steps.slice(native + 1, verify + 1)) {
    assert.doesNotMatch(step, /^      - (?:name: .*\n\s+)?(?:wait|wait-all|cancel):/m);
    assert.doesNotMatch(step, /^        (?:wait|wait-all|cancel):/m);
  }
  assert.equal(steps.filter((step) => /^        background: true$/m.test(step)).length, 1);
});
