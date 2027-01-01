// Fork: a stored save of a conversation as a server that compresses would have written it: the same archive, one zstd frame, sealed in the
// newer form. The form is spelled out here on purpose, so that a change of the reader alone turns a test red.
import { createCipheriv, createDecipheriv, createHash, randomBytes } from "node:crypto";
import { zstdCompressSync } from "node:zlib";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";

type Saved = { id: string; companyId: string; scopeDigest: string; reference: Record<string, unknown> };
const V1 = "paperclip.native-harness-object.v1", V2 = "paperclip.native-harness-object.v2";

export function compressedSave({ id, companyId, scopeDigest, reference }: Saved, stored: Buffer) {
  const record = JSON.parse(createLocalEncryptedCipher("read").decrypt(reference.material as never)) as { key: string; iv: string; tag: string; plaintext: { byteSize: number } };
  const key = Buffer.from(record.key, "base64"), iv = randomBytes(12), bound = (...form: string[]) => Buffer.from(JSON.stringify([...form, companyId, scopeDigest, id]));
  const open = createDecipheriv("aes-256-gcm", key, Buffer.from(record.iv, "base64")).setAAD(bound(V1)).setAuthTag(Buffer.from(record.tag, "base64"));
  const archive = Buffer.concat([open.update(stored), open.final()]);
  const seal = createCipheriv("aes-256-gcm", key, iv).setAAD(bound(V2, "zstd")), body = Buffer.concat([seal.update(zstdCompressSync(archive)), seal.final()]);
  const { storeCheck: _made, fullRead: _read, ...rest } = reference;
  return { body, reference: { ...rest, schema: V2, encoding: "zstd", plaintextBytes: archive.length, byteSize: body.length, sha256: createHash("sha256").update(body).digest("hex"),
    material: createLocalEncryptedCipher("write").encrypt(JSON.stringify({ ...record, schema: V2, encoding: "zstd", iv: iv.toString("base64"), tag: seal.getAuthTag().toString("base64") })) } };
}
