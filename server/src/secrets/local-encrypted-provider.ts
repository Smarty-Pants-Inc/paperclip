import { createCipheriv, createDecipheriv, createHash, createHmac, hkdfSync, randomBytes } from "node:crypto";
import { chmodSync, existsSync, linkSync, mkdirSync, readFileSync, statSync, unlinkSync, writeFileSync } from "node:fs";
import path from "node:path";
import { resolveDefaultSecretsKeyFilePath } from "../home-paths.js";
import type {
  PreparedSecretVersion,
  SecretProviderHealthCheck,
  SecretProviderModule,
  SecretProviderValidationResult,
  StoredSecretVersionMaterial,
} from "./types.js";
import { badRequest, HttpError } from "../errors.js";
import { SecretProviderClientError } from "./types.js";

interface LocalEncryptedMaterial extends StoredSecretVersionMaterial {
  scheme: "local_encrypted_v1";
  iv: string;
  tag: string;
  ciphertext: string;
  /** Fork: which master key encrypted this, as masterKeyId() names it. Material from before key changes has none. */
  keyId?: string;
}

export type LocalEncryptedKeyEnv = Partial<Record<
  "PAPERCLIP_SECRETS_MASTER_KEY" | "PAPERCLIP_SECRETS_MASTER_KEY_FILE" | "PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY", string | undefined
>>;

function resolveMasterKeyFilePath(env: LocalEncryptedKeyEnv = process.env) {
  const fromEnv = env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  if (fromEnv && fromEnv.trim().length > 0) return path.resolve(fromEnv.trim());
  return resolveDefaultSecretsKeyFilePath();
}

function decodeMasterKey(raw: string): Buffer | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;

  if (/^[A-Fa-f0-9]{64}$/.test(trimmed)) {
    return Buffer.from(trimmed, "hex");
  }

  try {
    const decoded = Buffer.from(trimmed, "base64");
    if (decoded.length === 32) return decoded;
  } catch {
    // ignored
  }

  if (Buffer.byteLength(trimmed, "utf8") === 32) {
    return Buffer.from(trimmed, "utf8");
  }
  return null;
}

/** Check the configured key without reading, creating, or changing key files. */
export function isValidLocalEncryptedMasterKey(raw: string): boolean {
  return decodeMasterKey(raw) !== null;
}

/** Whether a key is configured or on disk. Says nothing about whether it is valid or the right one. */
export function localEncryptedMasterKeyPresent(env: LocalEncryptedKeyEnv = process.env): boolean {
  return Boolean(env.PAPERCLIP_SECRETS_MASTER_KEY?.trim()) || existsSync(resolveMasterKeyFilePath(env));
}

// Fork: set once by the server's startup (master-key-startup.fork.ts). From then on a missing key is a lost key.
let keyCreationClosed = false;

/** From here on this process never makes a master key. With `createNow` it first makes the one a new instance needs. */
export function closeLocalEncryptedMasterKeyCreation(options: { createNow: boolean }): void {
  try {
    if (options.createNow) loadOrCreateMasterKey();
  } finally {
    keyCreationClosed = true;
  }
}

/** Fork: a short name for a master key. It identifies the key and does not reveal it. */
export function masterKeyId(key: Uint8Array): string {
  return createHash("sha256").update(key).digest("hex").slice(0, 12);
}

/** Fork: keys that open what they encrypted and never encrypt anything new, for the time of a key change. */
function readOnlyMasterKeys(env: LocalEncryptedKeyEnv = process.env): Buffer[] {
  return (env.PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY ?? "").split(/[\s,]+/).filter(Boolean).map((raw) => {
    const key = decodeMasterKey(raw);
    if (!key) throw badRequest("Invalid PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY (expected 32-byte base64 or 64-char hex keys, separated by commas)");
    return key;
  });
}

/** Fork: the key that encrypts comes first, then the read-only ones. */
function withReadOnlyKeys(masterKey: Buffer, env?: LocalEncryptedKeyEnv): Buffer[] {
  return [masterKey, ...readOnlyMasterKeys(env).filter((key) => !key.equals(masterKey))];
}

/** Fork: the names of this server's keys, the one that encrypts first. Never makes a key. */
export function localEncryptedMasterKeyIds(env: LocalEncryptedKeyEnv = process.env): string[] {
  return withReadOnlyKeys(loadOrCreateMasterKey(false, env), env).map(masterKeyId);
}

function loadOrCreateMasterKey(allowCreate = true, env: LocalEncryptedKeyEnv = process.env, options:{readOnly?:boolean}={}): Buffer {
  const envKeyRaw = env.PAPERCLIP_SECRETS_MASTER_KEY;
  if (envKeyRaw && envKeyRaw.trim().length > 0) {
    const fromEnv = decodeMasterKey(envKeyRaw);
    if (!fromEnv) {
      throw badRequest(
        "Invalid PAPERCLIP_SECRETS_MASTER_KEY (expected 32-byte base64, 64-char hex, or raw 32-char string)",
      );
    }
    return fromEnv;
  }

  const keyPath = resolveMasterKeyFilePath(env);
  if (existsSync(keyPath)) {
    if(options.readOnly){
      if((statSync(keyPath).mode&0o077)!==0)throw new Error("Secrets master key permissions are unsafe for inspection");
    }else enforceKeyFilePermissionsBestEffort(keyPath);
    const raw = readFileSync(keyPath, "utf8");
    const decoded = decodeMasterKey(raw);
    if (!decoded) {
      throw badRequest(`Invalid secrets master key at ${keyPath}`);
    }
    return decoded;
  }

  if (!allowCreate||options.readOnly) throw new Error(`Secrets master key file is missing: ${keyPath}`);
  if (keyCreationClosed) {
    throw new HttpError(503, "The secrets master key is missing, so this could not be encrypted. This server does not make a new key, because a new "
      + "one could not open what is already encrypted. Set PAPERCLIP_SECRETS_MASTER_KEY, or put the key file back, with the same key as before.",
    { code: "secrets_master_key_missing" });
  }
  const dir = path.dirname(keyPath);
  mkdirSync(dir, { recursive: true });
  const generated = randomBytes(32);
  const temporaryPath = `${keyPath}.${process.pid}.${randomBytes(12).toString("hex")}.tmp`;
  writeFileSync(temporaryPath, generated.toString("base64"), { encoding: "utf8", mode: 0o600, flag: "wx" });
  try {
    // A hard link publishes a complete file without overwriting a competitor's
    // key. Opening the destination with wx would expose an empty/partial file.
    try {
      linkSync(temporaryPath, keyPath);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "EEXIST") throw err;
    }
  } finally {
    unlinkSync(temporaryPath);
  }
  return loadOrCreateMasterKey(false, env);
}

/** Derive a purpose-specific instance secret without exposing or reusing the vault key. */
export function deriveLocalEncryptedInstanceSecret(purpose: string, env: LocalEncryptedKeyEnv = process.env, options: { allowCreate?: boolean;readOnly?:boolean } = {}): string {
  return deriveFromKey(loadOrCreateMasterKey(options.readOnly?false:options.allowCreate ?? true, env,{readOnly:options.readOnly}), purpose);
}

const deriveFromKey = (masterKey: Buffer, purpose: string) =>
  Buffer.from(hkdfSync("sha256", masterKey, Buffer.alloc(0), `paperclip:instance-secret:v1\0${purpose}`, 32)).toString("base64url");

// Fork: HKDF's first half. It leads to every secret derived from a master key and opens nothing the key itself encrypted.
const derivationRoot = (masterKey: Uint8Array) => createHmac("sha256", Buffer.alloc(32)).update(masterKey).digest();
const deriveFromRoot = (root: Uint8Array, purpose: string) =>
  createHmac("sha256", root).update(`paperclip:instance-secret:v1\0${purpose}`).update(Buffer.from([1])).digest("base64url");

/** Fork: the derivation roots of this server's keys, by key name. Kept, encrypted, when a key is retired. */
export function localEncryptedDerivationRoots(): Map<string, Buffer> {
  return new Map(withReadOnlyKeys(loadOrCreateMasterKey(false)).map((key) => [masterKeyId(key), derivationRoot(key)]));
}

let retiredDerivationRoots: Buffer[] = [];
/** Fork: set at startup. What a retired key's derived secrets encrypted for good, such as run traces, stays readable. */
export function setRetiredDerivationRoots(roots: Buffer[]): void {
  for (const root of retiredDerivationRoots) root.fill(0);
  retiredDerivationRoots = roots;
}

/**
 * Fork: a derived secret as each key of this server gives it, the encrypting key's first. New values use the first one.
 * A value from before a key change is recognised by one of the others. `retired` adds keys the server no longer has.
 */
export function deriveLocalEncryptedInstanceSecretsForReading(purpose: string, options: { allowCreate?: boolean; retired?: boolean } = {}): string[] {
  const active = withReadOnlyKeys(loadOrCreateMasterKey(options.allowCreate ?? true)).map((key) => deriveFromKey(key, purpose));
  return options.retired ? [...new Set([...active, ...retiredDerivationRoots.map(root => deriveFromRoot(root, purpose))])] : active;
}

/** Fork: the name of the key of this server that opens this material, or null when none does. */
export function localEncryptedMasterKeyIdOf(material: StoredSecretVersionMaterial, env: LocalEncryptedKeyEnv = process.env): string | null {
  for (const key of withReadOnlyKeys(loadOrCreateMasterKey(false, env), env)) {
    try { decryptBytesValue(key, asLocalEncryptedMaterial(material)).fill(0); return masterKeyId(key); } catch { /* another key's */ }
  }
  return null;
}

function enforceKeyFilePermissionsBestEffort(keyPath: string) {
  try {
    const mode = statSync(keyPath).mode & 0o777;
    if ((mode & 0o077) !== 0) {
      chmodSync(keyPath, 0o600);
    }
  } catch {
    // best effort only; health checks surface persistent permission problems.
  }
}

function sha256Hex(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

function prepareManagedVersion(value: string): PreparedSecretVersion {
  const masterKey = loadOrCreateMasterKey();
  const valueSha256 = sha256Hex(value);
  return {
    material: encryptValue(masterKey, value),
    valueSha256,
    fingerprintSha256: valueSha256,
    externalRef: null,
  };
}

async function inspectLocalEncryptedHealth(): Promise<SecretProviderHealthCheck> {
  try {
    readOnlyMasterKeys();
  } catch (err) {
    return { provider: "local_encrypted", status: "error", message: err instanceof Error ? err.message : String(err) };
  }
  const envKeyRaw = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
  if (envKeyRaw && envKeyRaw.trim().length > 0) {
    if (!decodeMasterKey(envKeyRaw)) {
      return {
        provider: "local_encrypted",
        status: "error",
        message:
          "PAPERCLIP_SECRETS_MASTER_KEY is invalid; expected 32-byte base64, 64-char hex, or raw 32-char string",
      };
    }
    return {
      provider: "local_encrypted",
      status: "ok",
      message: "Local encrypted provider is using PAPERCLIP_SECRETS_MASTER_KEY",
      backupGuidance: [
        "Back up the configured master key separately from the database.",
        "A restore needs both the database metadata and the same master key.",
      ],
      details: { keySource: "env" },
    };
  }

  const keyPath = resolveMasterKeyFilePath();
  if (!existsSync(keyPath) && keyCreationClosed) {
    return {
      provider: "local_encrypted",
      status: "error",
      message: `Secrets master key file is missing: ${keyPath}. Put the same key back; this server does not make a new one.`,
      details: { keySource: "file", keyFilePath: keyPath },
    };
  }
  if (!existsSync(keyPath)) {
    return {
      provider: "local_encrypted",
      status: "warn",
      message: `Secrets key file does not exist yet: ${keyPath}`,
      warnings: ["The first managed secret write will create this key file with 0600 permissions."],
      backupGuidance: [
        "Back up the key file together with database backups.",
        "The database alone cannot restore local encrypted secret values.",
      ],
      details: { keySource: "file", keyFilePath: keyPath },
    };
  }

  let mode: number | null = null;
  try {
    mode = statSync(keyPath).mode & 0o777;
  } catch (err) {
    return {
      provider: "local_encrypted",
      status: "error",
      message: `Could not stat secrets key file: ${err instanceof Error ? err.message : String(err)}`,
      details: { keySource: "file", keyFilePath: keyPath },
    };
  }

  try {
    const raw = readFileSync(keyPath, "utf8");
    if (!decodeMasterKey(raw)) {
      return {
        provider: "local_encrypted",
        status: "error",
        message: `Invalid key material in ${keyPath}`,
        details: { keySource: "file", keyFilePath: keyPath },
      };
    }
  } catch (err) {
    return {
      provider: "local_encrypted",
      status: "error",
      message: `Could not read secrets key file: ${err instanceof Error ? err.message : String(err)}`,
      details: { keySource: "file", keyFilePath: keyPath },
    };
  }

  // Windows has no POSIX permission bits: stat() reports 0o666 for any writable
  // file and chmod cannot restrict it, so this check would always warn there.
  const warnings =
    process.platform !== "win32" && mode !== null && (mode & 0o077) !== 0
      ? [`Secrets key file permissions are ${mode.toString(8)}; run chmod 600 ${keyPath}`]
      : [];
  return {
    provider: "local_encrypted",
    status: warnings.length > 0 ? "warn" : "ok",
    message: `Local encrypted provider configured with key file ${keyPath}`,
    warnings,
    backupGuidance: [
      "Back up the key file together with database backups.",
      "The database alone cannot restore local encrypted secret values.",
    ],
    details: { keySource: "file", keyFilePath: keyPath },
  };
}

function encryptBytesValue(masterKey: Buffer, plain: Buffer): LocalEncryptedMaterial {
  const iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", masterKey, iv);
  const encrypted = cipher.update(plain);
  const final = cipher.final();
  const ciphertext = final.length === 0 ? encrypted : Buffer.concat([encrypted, final]);
  const tag = cipher.getAuthTag();
  return {
    scheme: "local_encrypted_v1",
    keyId: masterKeyId(masterKey),
    iv: iv.toString("base64"),
    tag: tag.toString("base64"),
    ciphertext: ciphertext.toString("base64"),
  };
}

function encryptValue(masterKey: Buffer, value: string): LocalEncryptedMaterial {
  return encryptBytesValue(masterKey, Buffer.from(value, "utf8"));
}

function decryptBytesValue(masterKey: Buffer, material: LocalEncryptedMaterial): Buffer {
  const iv = Buffer.from(material.iv, "base64");
  const tag = Buffer.from(material.tag, "base64");
  const ciphertext = Buffer.from(material.ciphertext, "base64");
  const decipher = createDecipheriv("aes-256-gcm", masterKey, iv);
  decipher.setAuthTag(tag);
  try {
    const decrypted = decipher.update(ciphertext);
    const final = decipher.final();
    return final.length === 0 ? decrypted : Buffer.concat([decrypted, final]);
  } catch (err) {
    const keyFingerprint = masterKeyId(masterKey);
    throw new Error(
      `Secret decryption failed (master key fingerprint: ${keyFingerprint}). ` +
        `This usually means the master key does not match the key used to encrypt the secret. ` +
        `Original error: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
}

/** Fork: opens material with the key it names. Material without a name is tried with each key; only the right one opens it. */
function decryptWithKeys(keys: readonly Buffer[], material: LocalEncryptedMaterial): Buffer {
  const candidates = typeof material.keyId === "string" ? keys.filter((key) => masterKeyId(key) === material.keyId) : keys;
  if (candidates.length === 0) {
    throw new Error(`Secret decryption failed. This value was encrypted with the secrets master key ${material.keyId}, which this server does not have. `
      + "Add that key to PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY.");
  }
  let failure: unknown;
  for (const key of candidates) {
    try { return decryptBytesValue(key, material); } catch (err) { failure ??= err; }
  }
  throw failure;
}

function asLocalEncryptedMaterial(value: StoredSecretVersionMaterial): LocalEncryptedMaterial {
  if (
    value &&
    typeof value === "object" &&
    value.scheme === "local_encrypted_v1" &&
    typeof value.iv === "string" &&
    typeof value.tag === "string" &&
    typeof value.ciphertext === "string"
  ) {
    return value as LocalEncryptedMaterial;
  }
  throw badRequest("Invalid local_encrypted secret material");
}

function resolveLocalEncryptedValue<T>(operation: () => T): T {
  try {
    return operation();
  } catch (cause) {
    // This boundary contains only local key I/O and decryption, never database work.
    throw new SecretProviderClientError({
      code: "provider_unavailable", provider: "local_encrypted", operation: "resolveVersion",
      message: cause instanceof Error ? cause.message : "Local encrypted secret could not be resolved",
      cause,
    });
  }
}

const LOCAL_ENCRYPTED_MASTER_KEY = Symbol("local_encrypted_master_key");
const LOCAL_ENCRYPTED_READ_ONLY_KEYS = Symbol("local_encrypted_read_only_keys");

/** Reuse one resolved key within a single batch; reload it for the next operation. */
export function createLocalEncryptedCipher(mode: "read" | "write",options:{readOnly?:boolean}={}) {
  if(mode==="write"&&options.readOnly)throw badRequest("Read-only inspection cannot create an encryption writer");
  const masterKey = mode === "write"
    ? loadOrCreateMasterKey()
    : resolveLocalEncryptedValue(() => loadOrCreateMasterKey(false,process.env,options));
  const readKeys = resolveLocalEncryptedValue(() => withReadOnlyKeys(masterKey));
  return {
    [LOCAL_ENCRYPTED_MASTER_KEY]: masterKey,
    [LOCAL_ENCRYPTED_READ_ONLY_KEYS]: readKeys.slice(1),
    encrypt(value: string): StoredSecretVersionMaterial {
      return encryptValue(masterKey, value);
    },
    encryptBytes(plain: Buffer): StoredSecretVersionMaterial {
      return encryptBytesValue(masterKey, plain);
    },
    decrypt(material: StoredSecretVersionMaterial): string {
      return resolveLocalEncryptedValue(() => decryptWithKeys(readKeys, asLocalEncryptedMaterial(material)).toString("utf8"));
    },
    decryptBytes(material: StoredSecretVersionMaterial): Buffer {
      return resolveLocalEncryptedValue(() => decryptWithKeys(readKeys, asLocalEncryptedMaterial(material)));
    },
  };
}

/**
 * Return an independent copy of the resolved master key for off-thread worker
 * pools that transfer and zeroize their own buffer. Returns `null` for test
 * doubles that do not originate from `createLocalEncryptedCipher`.
 */
export function copyLocalEncryptedCipherKey(
  cipher: ReturnType<typeof createLocalEncryptedCipher>,
): Uint8Array | null {
  const key = (cipher as { [LOCAL_ENCRYPTED_MASTER_KEY]?: Buffer })[LOCAL_ENCRYPTED_MASTER_KEY];
  return key ? new Uint8Array(key) : null;
}

/** Fork: independent copies of the cipher's read-only keys, for the same worker pools. */
export function copyLocalEncryptedCipherReadOnlyKeys(cipher: ReturnType<typeof createLocalEncryptedCipher>): Uint8Array[] {
  const keys = (cipher as { [LOCAL_ENCRYPTED_READ_ONLY_KEYS]?: Buffer[] })[LOCAL_ENCRYPTED_READ_ONLY_KEYS] ?? [];
  return keys.map((key) => new Uint8Array(key));
}

export const localEncryptedProvider: SecretProviderModule = {
  id: "local_encrypted",
  descriptor() {
    return {
      id: "local_encrypted",
      label: "Local encrypted (default)",
      requiresExternalRef: false,
      supportsManagedValues: true,
      supportsExternalReferences: false,
      configured: true,
    };
  },
  async validateConfig(input): Promise<SecretProviderValidationResult> {
    const warnings: string[] = [];
    if (input?.deploymentMode === "authenticated" && input.strictMode !== true) {
      warnings.push("Strict secret mode should be enabled for authenticated deployments");
    }
    const health = await inspectLocalEncryptedHealth();
    if (health.status === "error") {
      throw badRequest(health.message);
    }
    warnings.push(...(health.warnings ?? []));
    return { ok: true, warnings };
  },
  async createSecret(input) {
    return prepareManagedVersion(input.value);
  },
  async createVersion(input) {
    return prepareManagedVersion(input.value);
  },
  async linkExternalSecret() {
    throw badRequest("local_encrypted does not support external reference secrets");
  },
  async resolveVersion(input) {
    return createLocalEncryptedCipher("read").decrypt(input.material);
  },
  async deleteOrArchive() {
    // Secret metadata deletion is handled in Paperclip DB; the local key is shared and must remain.
  },
  async healthCheck() {
    return inspectLocalEncryptedHealth();
  },
};
