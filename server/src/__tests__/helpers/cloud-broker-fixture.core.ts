import { createCipheriv, createHash, diffieHellman, generateKeyPairSync, hkdfSync, randomBytes, randomUUID, verify } from "node:crypto";
/** The connector client's config (paperclip-cloud-connector.ts PaperclipCloudConnectorConfig), spelled out so this file stands alone. */
type PaperclipCloudConnectorConfig = { baseUrl: string; instanceId: string; environment: "test"; signPrivateKey: string; sealPrivateKey: string };

/**
 * The Paperclip Cloud broker as a boundary fixture: the REAL connector client (signed requests, sealed credentials,
 * response checks) talks to it through the client's own injected `request`, exactly where the network would be. Nothing
 * inside Paperclip is replaced. It verifies each request's signature and audience, answers the connector's status,
 * session, claim, refresh and revoke operations, and seals each credential to the instance's real seal key with the
 * wire format the client opens (X25519, HKDF-SHA256, AES-256-GCM).
 *
 * `serve-cloud-broker-fixture.mjs` serves `request` over loopback HTTP, so a TEST stack can point
 * PAPERCLIP_CLOUD_CONNECTOR_BASE_URL at it; the connector accepts http only on loopback.
 */
const SEAL_ALGORITHM = "X25519-HKDF-SHA256-A256GCM";

export type CloudBrokerCall = { operation: string; subject: string; companyId: string; profile: string | null };

const decode = (value: string) => JSON.parse(Buffer.from(value, "base64url").toString("utf8")) as Record<string, unknown>;

export function cloudBrokerFixture(options: {
  baseUrl?: string;
  instanceId?: string;
  profiles?: readonly string[];
  /** Overrides the access token a claim or refresh hands out. */
  accessToken?: string;
} = {}) {
  const baseUrl = (options.baseUrl ?? "https://broker.fixture.test").replace(/\/$/, "");
  const instanceId = options.instanceId ?? "fixture-instance";
  const environment = "test" as const;
  const signing = generateKeyPairSync("ed25519");
  const sealing = generateKeyPairSync("x25519");
  const config: PaperclipCloudConnectorConfig = {
    baseUrl, instanceId, environment,
    signPrivateKey: signing.privateKey.export({ type: "pkcs8", format: "pem" }) as string,
    sealPrivateKey: sealing.privateKey.export({ type: "pkcs8", format: "pem" }) as string,
  };
  const recipientRaw = Buffer.from((sealing.publicKey.export({ format: "jwk" }) as { x: string }).x, "base64url");
  const calls: CloudBrokerCall[] = [];
  const revoked: string[] = [];

  function seal(purpose: "initial" | "access", provider: string, profile: string, scopes: readonly string[], plaintext: Record<string, unknown>) {
    const ephemeral = generateKeyPairSync("x25519");
    const ephemeralRaw = Buffer.from((ephemeral.publicKey.export({ format: "jwk" }) as { x: string }).x, "base64url");
    const aad = Buffer.from([1, SEAL_ALGORITHM, purpose, instanceId, environment, provider, profile, [...scopes].sort().join(" ")].join("\n"), "utf8");
    const key = Buffer.from(hkdfSync("sha256", diffieHellman({ privateKey: ephemeral.privateKey, publicKey: sealing.publicKey }),
      Buffer.concat([ephemeralRaw, recipientRaw]),
      provider === "google" && profile === "workspace.all" ? createHash("sha256").update(aad).digest() : aad, 32));
    const iv = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", key, iv, { authTagLength: 16 });
    cipher.setAAD(aad);
    const ciphertext = Buffer.concat([cipher.update(JSON.stringify(plaintext), "utf8"), cipher.final(), cipher.getAuthTag()]);
    return { v: 1, alg: SEAL_ALGORITHM, purpose, provider, profile, epk: ephemeralRaw.toString("base64url"), iv: iv.toString("base64url"), ct: ciphertext.toString("base64url") };
  }

  const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

  async function request(input: string | URL | Request, init?: RequestInit): Promise<Response> {
    const url = new URL(typeof input === "string" || input instanceof URL ? input : input.url);
    let body: { request?: string; refreshToken?: string; token?: string };
    let parts: string[];
    let payload: Record<string, unknown>;
    let signatureValid: boolean;
    try {
      body = JSON.parse(String(init?.body ?? "{}")) as { request?: string; refreshToken?: string; token?: string };
      parts = String(body.request ?? "").split(".");
      if (parts.length !== 3) return json({ error: "bad_request" }, 400);
      signatureValid = verify(null, Buffer.from(`${parts[0]}.${parts[1]}`, "utf8"), signing.publicKey, Buffer.from(parts[2]!, "base64url"));
      payload = decode(parts[1]!);
    } catch { return json({ error: "bad_request" }, 400); }
    if (!signatureValid || payload.iss !== instanceId || payload.env !== environment || payload.aud !== url.toString()) return json({ error: "unauthorized" }, 401);
    const subject = String(payload.sub), companyId = String(payload.cid);
    const profile = typeof payload.prf === "string" ? payload.prf : null;
    const provider = typeof payload.prv === "string" ? payload.prv : "google";
    const scopes = Array.isArray(payload.scp) ? payload.scp.map(String) : [];
    const operation = url.pathname.replace(/^\/v1\/connector\//, "");
    calls.push({ operation, subject, companyId, profile });
    const credentials = (purpose: "initial" | "access", refreshToken: string | null) => ({
      v: 1, accessToken: options.accessToken ?? `access-${randomUUID()}`, refreshToken, tokenType: "Bearer",
      accessTokenExpiresAt: new Date(Date.now() + 3_600_000).toISOString(), refreshTokenExpiresAt: null, scopes,
      subject, companyId, instanceId, environment, provider, profile, purpose,
    });
    switch (operation) {
      case "instance-status":
        return json({ active: true, status: "active", profiles: options.profiles ?? ["gmail.draft"] });
      case "sessions":
        return json({
          confirmationUrl: `${baseUrl}/connections/confirm?state=${encodeURIComponent(String(payload.rst ?? ""))}`,
          expiresAt: new Date(Date.now() + 600_000).toISOString(),
        });
      case "claims": {
        const { purpose: _purpose, ...plain } = credentials("initial", `refresh-${randomUUID()}`);
        return json({ sealed: seal("initial", provider, profile!, scopes, plain) });
      }
      case "refresh": {
        const { purpose: _purpose, ...plain } = credentials("access", body.refreshToken ?? null);
        return json({ sealed: seal("access", provider, profile!, scopes, plain) });
      }
      case "revoke":
        if (body.token) revoked.push(body.token);
        return new Response(null, { status: 204 });
      default:
        return json({ error: "not_found" }, 404);
    }
  }

  return { config, request, calls, revoked };
}
