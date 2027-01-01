import type { RequestHandler } from "express";
import type { CallJoining } from "../services/activity-log.js";
import type { callActivityQueue } from "../services/call-activity-queue.js";
import { observeRequest } from "./idle-admission.js";
import { logger } from "./logger.js";

// A refusal can follow a committed change. The status describes the reply,
// not whether the handler saved anything.
function recordsCall(method: string) {
  return ["POST", "PUT", "PATCH", "DELETE"].includes(method);
}

// Express restores baseUrl as errors unwind. Capture it at route selection,
// mapping only known static mounts: never concatenate a resolved mount, URL,
// parameter or request path into an activity row.
function pattern(base: string, path: unknown) {
  if (typeof path !== "string" || !path.startsWith("/")) return "unknown";
  const mount = ["", "/api", "/api/companies", "/api/auth"].find(prefix => prefix === base.toLowerCase());
  return mount === undefined ? "unknown" : mount + path;
}

export function boardKeyActivity(queue: ReturnType<typeof callActivityQueue>): RequestHandler {
  return (req, res, next) => {
    const { source, keyId, userId, companyIds } = req.actor;
    const { method, boardKeyName: keyName } = req;
    if (source !== "board_key" || !keyId || !userId || !recordsCall(method)) return next();

    // Authentication has already intersected active memberships with the
    // key's restriction. A key can outlive membership in its own company.
    const active = new Set(companyIds);
    const fixedCompany = active.size === 1 ? active.values().next().value : undefined;
    const checked = new Set<string>();
    let route = "unknown";
    if (!fixedCompany) req.noteBoardCallCompany = (id, passed = true) => {
      if (passed && active.has(id)) checked.add(id);
      else checked.delete(id);
    };

    let joining: CallJoining | undefined;
    let job: Promise<void> | undefined;
    req.noteBoardCallJoining = (note, principalId = userId) => {
      if (principalId === userId) joining = note;
    };
    req.holdBoardCall = work => { job = work; };

    // Snapshot the outcome at close, not at the end of an async handler
    // which might attempt to answer an already disconnected client.
    let answer: number | "client_left" = "client_left";
    if (!res.closed) res.once("finish", () => { answer = res.statusCode; });
    const record = () => {
      const companyId = fixedCompany ?? (checked.size === 1 ? checked.values().next().value : undefined);
      if (!companyId && !joining) {
        logger.warn({ keyId, method, route }, "No unique company for board key call");
        return;
      }
      queue.add({
        companyId: companyId ?? "", actorType: "user", actorId: userId, action: "board_api_key.called",
        entityType: "board_api_key", entityId: keyId, details: { keyName, method, route, answer },
      }, joining);
    };
    // The job may establish membership after the 202. Its row waits for it,
    // also if it fails. Neither other rows nor the idle count wait.
    const end = queue.begin(record);
    const closed = () => {
      if (job) void job.then(end, end);
      else end();
    };
    const tracked = observeRequest(req, {
      route: (base, path) => { route = pattern(base, path); },
      closed,
    });
    // Drain-control endpoints deliberately bypass HTTP work tracking.
    if (!tracked) {
      if (res.closed) closed();
      else res.once("close", closed);
    }
    next();
  };
}
