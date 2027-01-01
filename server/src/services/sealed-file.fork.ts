import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import { createLocalEncryptedCipher } from "../secrets/local-encrypted-provider.js";

// Both formats store a 12-byte nonce, a 16-byte authentication tag, then
// ciphertext. The caller supplies the format-specific associated data.
const nonceBytes = 12;
export const sealedHeaderBytes = nonceBytes + 16;
export const newFileKey = () => randomBytes(32);

export function startSeal(key: Buffer, aad: Buffer) {
  const iv = randomBytes(nonceBytes);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  cipher.setAAD(aad);
  return { cipher, header: () => Buffer.concat([iv, cipher.getAuthTag()]) };
}

export function startOpen(key: Buffer, aad: Buffer, header: Buffer) {
  if (header.length !== sealedHeaderBytes) throw new Error("invalid_sealed_header");
  const decipher = createDecipheriv("aes-256-gcm", key, header.subarray(0, nonceBytes));
  decipher.setAAD(aad);
  decipher.setAuthTag(header.subarray(nonceBytes));
  return decipher;
}

// Event commands supply the exact read-only cipher they verified at
// startup. Checkpoint callers keep their existing provider modes.
export type FileCipher = Pick<ReturnType<typeof createLocalEncryptedCipher>, "encryptBytes" | "decryptBytes">;

export function wrapFileKey(key: Buffer, binding: Buffer, master: "read" | "write" | FileCipher) {
  const cipher = typeof master === "string" ? createLocalEncryptedCipher(master) : master;
  const plain = Buffer.concat([binding, key]);
  try { return cipher.encryptBytes(plain); }
  finally { plain.fill(0); }
}

export function unwrapFileKey(wrapped: Record<string, unknown>, binding: Buffer,
  cipher: FileCipher = createLocalEncryptedCipher("read")) {
  const plain = cipher.decryptBytes(wrapped);
  try {
    if (plain.length !== 64 || !plain.subarray(0, 32).equals(binding)) return null;
    return Buffer.from(plain.subarray(32));
  } finally { plain.fill(0); }
}
