// Cross-repository proof: real writer process, versioned loopback S3 and the
// server's disposable Postgres. The external model's test driver sends /live.
import { spawn } from "node:child_process";
import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { CreateBucketCommand, PutBucketVersioningCommand, S3Client } from "@aws-sdk/client-s3";
import { expect, vi } from "vitest";

const sum = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
export async function historyWriter(company: string, database: string) {
  const api = "https://127.0.0.1:44211", endpoint = "http://127.0.0.1:8333";
  const root = await mkdtemp(join(tmpdir(), "writer-")), bucketName = "test-" + randomUUID();
  const client = new S3Client({ endpoint, forcePathStyle: true, region: "us-east-1", credentials: { accessKeyId: "test", secretAccessKey: "test" } });
  await client.send(new CreateBucketCommand({ Bucket: bucketName }));
  await client.send(new PutBucketVersioningCommand({ Bucket: bucketName, VersioningConfiguration: { Status: "Enabled" } }));
  client.destroy();
  const key = randomBytes(32), token = randomBytes(32).toString("hex"), sdk = resolve(import.meta.dirname, "../../..");
  const store = (role: string) => ({ [`HISTORY_PI_${role}_BUCKET`]: bucketName, [`HISTORY_PI_${role}_ENDPOINT`]: endpoint,
    [`HISTORY_PI_${role}_PREFIX`]: "test-first", [`HISTORY_PI_${role}_ACCESS_KEY_ID`]: "test-" + role, [`HISTORY_PI_${role}_SECRET_ACCESS_KEY`]: "test-" + role });
  const writer = spawn(process.env.TEST_BUN!, ["--no-env-file", "src/pi-ingest-main.ts"], {
    cwd: process.env.TEST_HISTORY_WRITER!, stdio: "ignore", env: { PATH: process.env.PATH, HOME: root, TMPDIR: root,
      HISTORY_PI_INGEST_ENABLED: "1", HISTORY_PI_INGEST_COMPANY: company, HISTORY_PI_INGEST_RUN_KEY: key.toString("hex"),
      HISTORY_PI_INGEST_AGENTS: "*", HISTORY_PI_CHECKER_EVENTS_PATH: join(root,"events"), HISTORY_PI_INGEST_PORT: "44211",
      HISTORY_PI_INGEST_TLS_CERT: process.env.NODE_EXTRA_CA_CERTS, HISTORY_PI_INGEST_TLS_KEY: process.env.TEST_WRITER_TLS_KEY,
      HISTORY_PI_SDK_ROOT: sdk, HISTORY_PI_NATIVE_JOURNAL_SHA256: sum(await readFile(join(sdk, "src/services/object-byte-journal.ts"))),
      HISTORY_PI_INGEST_DATABASE_URL: database, HISTORY_PI_INGEST_ONE_OBJECT: "1", HISTORY_PI_INGEST_STEP_BACK: "1",
      HISTORY_PI_CONTINUATION_ENABLED: "1", HISTORY_PI_READER_TOKEN: token, ...store("ARCHIVE"), ...store("PROBE") } });
  const stop = async () => {
    if (writer.exitCode != null || writer.signalCode != null) return;
    writer.kill("SIGCONT");
    const exited = once(writer, "exit");
    writer.kill();
    await exited;
  };
  try {
    await expect.poll(async () => fetch(api + "/ready").then(r => r.status, () => writer.exitCode), {timeout: 10000}).toBe(404);
  } catch (error) { await stop(); throw error; }
  vi.stubEnv("PAPERCLIP_PI_HISTORY_READER_TOKEN", token);
  vi.stubEnv("PAPERCLIP_PI_HISTORY_WRITER_URL", api);
  const auth = (id: string) => {
    const until = Math.floor(Date.now() / 1000) + 3600;
    const mac = createHmac("sha256", key).update(`pi-history-run-v1\n${company}\n${id}\n${until}`).digest("base64url");
    return `Bearer pr1.${id}.${until}.${mac}`;
  };
  return { stop, pause: () => writer.kill("SIGSTOP"), async upload(runId: string, file: string, prior?: { end: number; part: number }) {
    const bytes = Buffer.from(file), sessionId = JSON.parse(file.split("\n")[0]!).id;
    const authorization = auth(runId);
    const { end: start, part } = prior ?? await (await fetch(api + "/v1/next/" + runId + "/" + sessionId, { headers: { authorization } })).json();
    const body = bytes.subarray(start), source = { runId, ...(part > 1 ? { part } : {}), live: true, layout: "pi_history_v1",
      streams: [{ sessionId, start, end: bytes.length, sha256: sum(body), throughSha256: sum(bytes), prefixSha256: sum(bytes.subarray(0, start)) }] };
    const response = await fetch(api + "/v1/live/" + runId + "/" + sessionId + (part > 1 ? "/" + part : ""),
      { method: "PUT", headers: { authorization, "x-pi-source": Buffer.from(JSON.stringify(source)).toString("base64url") }, body });
    return { status: response.status, part: part + 1, end: bytes.length, start };
  } };
}
