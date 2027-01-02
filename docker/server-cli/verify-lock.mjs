import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const read = (file) => JSON.parse(readFileSync(new URL(file, import.meta.url), "utf8"));
const manifest = read("package.json");
const { packages, lockfileVersion } = read("package-lock.json");
assert.equal(lockfileVersion, 3);
assert.deepEqual(packages[""].dependencies, manifest.dependencies, "CLI manifest and lock disagree");
assert.equal(Object.keys(manifest.dependencies).length, 5);
for (const [name, version] of Object.entries(manifest.dependencies)) {
  assert.match(version, /^\d+\.\d+\.\d+$/, `Expected an exact stable version of ${name}`);
  assert.equal(packages[`node_modules/${name}`]?.version, version, `Wrong locked version of ${name}`);
}

const byName = new Map();
for (const [path, entry] of Object.entries(packages)) {
  if (!path) continue;
  const name = entry.name ?? path.split("node_modules/").at(-1);
  assert.match(name, /^(?:@[a-z0-9._-]+\/)?[a-z0-9._-]+$/i);
  assert.match(entry.integrity, /^sha512-[A-Za-z0-9+/]{86}==$/, `Missing or invalid sum for ${path}`);
  if (!byName.has(name)) byName.set(name, []);
  byName.get(name).push(entry);
}

const cutoff = Date.now() - 3 * 24 * 60 * 60 * 1000;
const queue = byName.entries();
async function checkPackages() {
  for (const [name, entries] of queue) {
    const res = await fetch(`https://registry.npmjs.org/${name.replace("/", "%2f")}`, {
      headers: { Accept: "application/json" },
      signal: AbortSignal.timeout(30_000),
    });
    if (!res.ok) throw new Error(`npm lookup for ${name} returned ${res.status}`);
    const metadata = await res.json();
    for (const { version, resolved, integrity } of entries) {
      const key = `${name}@${version}`;
      const published = metadata.time?.[version];
      assert(Date.parse(published) <= cutoff, `${key} is under three days old or has no publish time: ${published}`);
      const dist = metadata.versions?.[version]?.dist;
      assert.equal(dist?.integrity, integrity, `Wrong sum for ${key}`);
      assert.equal(dist.tarball, resolved, `Wrong tarball for ${key}`);
    }
  }
}
await Promise.all(Array.from({ length: 4 }, checkPackages));
console.log(`Verified release ages and sums for ${Object.keys(packages).length - 1} locked packages.`);
