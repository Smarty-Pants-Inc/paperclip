// Only the Google side of the exchange is synthetic. The browser intercepts
// authorization and returns a code carrying the test identity and nonce.
import { generateKeyPairSync, sign } from "node:crypto";

if (process.env.NODE_ENV === "test") {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const issuer = "https://accounts.google.com";
  const keys = "https://www.googleapis.com/oauth2/v3/certs";
  const exchange = "https://oauth2.googleapis.com/token";
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (input, init) => {
    const url = input instanceof Request ? input.url : String(input);
    if (url === issuer + "/.well-known/openid-configuration") {
      return Response.json({
        issuer, authorization_endpoint: issuer + "/o/oauth2/v2/auth", token_endpoint: exchange,
        jwks_uri: keys, id_token_signing_alg_values_supported: ["ES256"],
      });
    }
    if (url === keys) {
      return Response.json({ keys: [{ ...publicKey.export({ format: "jwk" }), kid: "fixture", alg: "ES256", use: "sig" }] });
    }
    if (url === exchange) {
      const code = new URLSearchParams(String(init.body)).get("code");
      const { email, nonce } = JSON.parse(Buffer.from(code, "base64url").toString());
      if (email === "offline") throw new Error("Google offline");
      const now = Math.floor(Date.now() / 1000);
      const claims = {
        iss: issuer, aud: "playwright-client", sub: "subject-" + email, iat: now, exp: now + 120,
        nonce, email, email_verified: true, hd: email.split("@")[1],
      };
      const data = encode({ alg: "ES256", kid: "fixture" }) + "." + encode(claims);
      const signature = sign("sha256", Buffer.from(data), { key: privateKey, dsaEncoding: "ieee-p1363" });
      return Response.json({
        token_type: "Bearer", access_token: "fixture", id_token: data + "." + signature.toString("base64url"),
      });
    }
    if (new URL(url).hostname.endsWith("googleapis.com") || url.startsWith(issuer)) throw new Error("Unexpected provider URL");
    return realFetch(input, init);
  };
}
