// Fork-only file: the SSH key that was made for one environment, and when it goes. A key pasted into an environment is
// saved as a secret of its own. It goes when a new pasted key replaces it, and when the environment is deleted. A secret
// that a request only names, or that somebody picked for the environment, was not made for it and always stays.
import { eq, sql } from "drizzle-orm";
import { companySecretBindings, companySecrets, environments, type Db } from "@paperclipai/db";
import type { Environment } from "@paperclipai/shared";
import { parseObject } from "../adapters/utils.js";
import { logger } from "../middleware/logger.js";
import { secretService } from "./secrets.js";

// A saved configuration keeps an id as it was sent, also in capital letters. The database gives ids in small ones.
const keyIdOf = (config: unknown) => {
  const { secretId } = parseObject(parseObject(config).privateKeySecretRef);
  return typeof secretId === "string" ? secretId.toLowerCase() : null;
};

function wasMadeFor(environment: Environment, secret: typeof companySecrets.$inferSelect) {
  if (secret.scope !== "company" || secret.managedMode !== "paperclip_managed") return false;
  const mark = secret.providerMetadata?.madeForEnvironmentId;
  if (mark !== undefined) return mark === environment.id;
  // A key from before the mark: its name and description were built from the environment's name, which is unique.
  return secret.name.startsWith("environment-ssh-") && secret.description === `Secret for ${environment.name} private-key.`;
}

/** Whether an agent, a variable, a connection or another environment still uses the secret. */
async function isUsed(db: Db, secretId: string) {
  const [bound] = await db.select({ id: companySecretBindings.id }).from(companySecretBindings)
    .where(eq(companySecretBindings.secretId, secretId)).limit(1);
  // Every variable that takes a secret is bound; a field of a configuration may not be.
  const [named] = await db.select({ id: environments.id }).from(environments)
    .where(sql`strpos(lower(${environments.config}::text), ${secretId}) > 0`).limit(1);
  return Boolean(bound || named);
}

/**
 * Whether the secret goes with the environment that used it as its key. Call this once the environment and its bindings
 * are gone. The key of a Tailscale pairing goes too: it opens a machine, and it is made just before its environment is
 * saved (connectors/tailscale/pairing.ts), so nothing says for which one.
 */
export async function keyGoesWithEnvironment(db: Db, environment: Environment, savedId: string) {
  const keyId = savedId.toLowerCase();
  // A secret that the vault doesn't know can't be lost: removing it does nothing.
  const [known] = await secretService(db).describeSecretRefs([{ secretId: keyId, configPath: "privateKeySecretRef" }]);
  if (!known) return true;
  const [secret] = await db.select().from(companySecrets).where(eq(companySecrets.id, keyId));
  if (!secret) return false;
  const fromPairing = secret.scope === "company" && secret.name.startsWith("Tailscale SSH ") && typeof secret.providerMetadata?.sshPublicKey === "string";
  return (fromPairing || wasMadeFor(environment, secret)) && !await isUsed(db, keyId);
}

/**
 * Call this once the save has worked. It marks a pasted key's secret as made for this environment, and removes the one
 * that it replaced. `sent` is the configuration as the request asked for it, with what it left out filled in from
 * `before`: a request that names another secret, or none, replaces nothing here.
 */
export async function settleEnvironmentKeys(db: Db, { before, after, sent }: { before?: Environment; after: Environment; sent: unknown }) {
  const { privateKey } = parseObject(sent);
  const made = after.driver === "ssh" && typeof privateKey === "string" && privateKey.trim() ? keyIdOf(after.config) : null;
  if (!made) return;
  const replaced = before?.driver === "ssh" ? keyIdOf(before.config) : null;
  try {
    await db.update(companySecrets).set({ providerMetadata: { madeForEnvironmentId: after.id } }).where(eq(companySecrets.id, made));
    if (!before || !replaced || keyIdOf(sent) !== replaced) return;
    const [secret] = await db.select().from(companySecrets).where(eq(companySecrets.id, replaced));
    if (!secret || !wasMadeFor(before, secret) || await isUsed(db, replaced)) return;
    await secretService(db).remove(replaced);
  } catch (err) {
    // The new key is saved and in use. An old one that couldn't go stays among the company's secrets.
    logger.warn({ err, environmentId: after.id }, "could not settle an environment's keys");
  }
}
