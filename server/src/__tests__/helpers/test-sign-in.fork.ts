import { randomUUID } from "node:crypto";
import type { Express } from "express";
import type { Db } from "@paperclipai/db";
import request from "supertest";
import { createBetterAuthHandler, createBetterAuthInstance, resolveBetterAuthSession } from "../../auth/better-auth.js";
import type { Config } from "../../config.js";

/**
 * The server's own sign-in for a suite's app: `mount` it before the body parser, give `resolveSession` to the actor
 * middleware, and `signUp` a person to get their id and their browser session's cookie. The suite sets
 * BETTER_AUTH_SECRET, and turns the sign-in's rate limit off when it signs up many people at once.
 */
export function testSignIn(db: Db, origin: string) {
  const auth = createBetterAuthInstance(db, { deploymentMode: "authenticated", deploymentExposure: "private",
    authBaseUrlMode: "explicit", authPublicBaseUrl: origin, authDisableSignUp: false, allowedHostnames: [], port: 3100 } as unknown as Config, [origin]);
  return {
    mount: (app: Express) => { app.all("/api/auth/{*authPath}", createBetterAuthHandler(auth)); },
    resolveSession: (req: Parameters<typeof resolveBetterAuthSession>[1]) => resolveBetterAuthSession(auth, req),
    async signUp(app: Express, name: string) {
      const res = await request(app).post("/api/auth/sign-up/email").set("Origin", origin)
        .send({ name, email: `${randomUUID()}@example.test`, password: randomUUID() });
      if (res.status !== 200) throw new Error(`Sign-up answered ${res.status}: ${res.text}`);
      const cookie = (res.get("Set-Cookie") ?? []).map(value => value.split(";", 1)[0]).join("; ");
      return { userId: res.body.user.id as string, cookie };
    },
  };
}
