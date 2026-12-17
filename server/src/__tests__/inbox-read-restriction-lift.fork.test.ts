// Fork: the inbox:read grant of an agent that is under an agent-level restriction (a low-trust policy) is
// retired in the same transaction as the write that lifts that restriction. Otherwise the lift would revive
// a read right nobody has re-granted. Every writer of an agent's permissions is covered: a package import
// with Replace, the permission edit, the generic configuration update (the managed reset and a config
// rollback go through it) and a plugin's policy update.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { activityLog, agents, authUsers, companyMemberships, principalPermissionGrants } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { accessService } from "../services/access.js";
import { agentService } from "../services/agents.js";
import { companyPortabilityService } from "../services/company-portability.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("inbox:read grant and a lifted restriction (fork)", () => {
  const ctx = useEmbeddedPostgres("inbox-read-restriction-lift-");

  const lowTrust = () => ({
    canCreateAgents: false,
    trustPreset: LOW_TRUST_REVIEW_PRESET,
    authorizationPolicy: { trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, rootIssueId: randomUUID() } },
  });

  async function seed() {
    const f = await seedCompanyWithBoardAccess(ctx.db, "Restriction lift");
    await ctx.db.insert(authUsers).values({
      id: f.userId, name: "Owner", email: `${f.userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    return f;
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  /** An active agent with an unscoped inbox:read grant, restricted by an agent-level low-trust policy. */
  async function restrictedReader(f: Fixture, name = `Reader ${randomUUID()}`, permissions: Record<string, unknown> = lowTrust()) {
    const [agent] = await ctx.db.insert(agents).values({
      companyId: f.companyId, name, adapterType: "process", status: "idle", permissions,
    }).returning();
    await ctx.db.insert(companyMemberships).values({
      companyId: f.companyId, principalType: "agent", principalId: agent!.id, status: "active", membershipRole: "member",
    });
    await ctx.db.insert(principalPermissionGrants).values({
      companyId: f.companyId, principalType: "agent", principalId: agent!.id, permissionKey: "inbox:read", scope: null,
    });
    return agent!;
  }

  const grants = (agentId: string) => ctx.db.select().from(principalPermissionGrants).where(and(
    eq(principalPermissionGrants.principalId, agentId), eq(principalPermissionGrants.permissionKey, "inbox:read")));
  const canRead = async (f: Fixture, agentId: string) => (await accessService(ctx.db).decide({
    actor: { type: "agent", agentId, companyId: f.companyId, source: "agent_key" },
    action: "inbox:read", resource: { type: "company", companyId: f.companyId }, scope: { userId: f.userId },
  })).allowed;
  const retiredRows = (companyId: string) => ctx.db.select().from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.action, "agent.inbox_read_grant_retired_on_restriction_lift")));

  async function expectRetired(f: Fixture, agent: { id: string }, label: string) {
    expect(await grants(agent.id), `${label}: grant`).toEqual([]);
    expect(await canRead(f, agent.id), `${label}: read`).toBe(false);
    expect(await retiredRows(f.companyId), `${label}: log`).toEqual([expect.objectContaining({
      entityId: agent.id, details: expect.objectContaining({ reason: "restriction_lifted_inbox_read_retired" }),
    })]);
  }

  it("a Replace import that lifts the low-trust policy retires the retained grant, says so, and logs it", async () => {
    const f = await seed();
    const agent = await restrictedReader(f, "reader"); // Replace pairs by slug
    expect(await canRead(f, agent.id), "restricted: cannot read").toBe(false);
    const files = {
      "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
      "agents/reader/AGENTS.md": '---\nname: "reader"\nslug: reader\nkind: agent\nrole: engineer\n---\nInstructions.\n',
      ".paperclip.yaml": "schema: paperclip/v1\nagents:\n  reader:\n    adapter:\n      type: claude_local\n      config: {}\n",
    };
    const result = await companyPortabilityService(ctx.db).importBundle({
      source: { type: "inline", files }, include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company", companyId: f.companyId }, collisionStrategy: "replace",
    }, f.userId);

    expect(result.agents.map((entry) => entry.action)).toContain("updated");
    const [after] = await ctx.db.select().from(agents).where(eq(agents.id, agent.id));
    expect(JSON.stringify(after!.permissions)).not.toContain(LOW_TRUST_REVIEW_PRESET); // the restriction really is gone
    await expectRetired(f, agent, "replace import");
    expect(result.warnings.join("\n")).toContain("inbox:read");
  });

  it("the permission edit, the generic configuration update and a plugin policy update each retire it too", async () => {
    const f = await seed();
    const svc = agentService(ctx.db);
    const services = buildHostServices(ctx.db, "plugin-record-id", "policy-extension", {
      forPlugin: () => ({ emit: vi.fn(), subscribe: vi.fn(), clear: vi.fn() }),
    } as never);
    try {
      // The plugin writes only the authorization policy, so its agent is restricted by that policy alone.
      const policyOnly = () => ({ canCreateAgents: false, authorizationPolicy: lowTrust().authorizationPolicy });
      const writers: Array<[string, Record<string, unknown>, (agentId: string) => Promise<unknown>]> = [
        ["permission edit", lowTrust(), (id) => svc.updatePermissions(id, { canCreateAgents: false, canAssignTasks: true, trustPreset: "standard", authorizationPolicy: {} })],
        ["configuration update", lowTrust(), (id) => svc.update(id, { permissions: { canCreateAgents: false } })],
        ["plugin policy update", policyOnly(), (id) => services.authorization.updatePolicy({
          companyId: f.companyId, resourceType: "agent", resourceId: id, policy: null } as never)],
      ];
      for (const [label, permissions, lift] of writers) {
        const agent = await restrictedReader(f, undefined, permissions);
        expect(await canRead(f, agent.id), `${label}: restricted before`).toBe(false);
        await lift(agent.id);
        const [after] = await ctx.db.select().from(agents).where(eq(agents.id, agent.id));
        expect(JSON.stringify(after!.permissions), `${label}: restriction gone`).not.toContain("rootIssueId");
        expect(await grants(agent.id), label).toEqual([]);
        expect(await canRead(f, agent.id), label).toBe(false);
        expect((await retiredRows(f.companyId)).filter((row) => row.entityId === agent.id), label).toHaveLength(1);
      }
    } finally { services.dispose(); }
  });

  it("a write that leaves the restriction in place, or that restricts an unrestricted agent, keeps the grant", async () => {
    const f = await seed();
    const svc = agentService(ctx.db);
    const stays = await restrictedReader(f);
    await svc.updatePermissions(stays.id, { canCreateAgents: false, canAssignTasks: true });
    expect(await grants(stays.id), "still low-trust").toHaveLength(1);

    const [open] = await ctx.db.insert(agents).values({
      companyId: f.companyId, name: `Open ${randomUUID()}`, adapterType: "process", status: "idle", permissions: { canCreateAgents: false },
    }).returning();
    await ctx.db.insert(companyMemberships).values({
      companyId: f.companyId, principalType: "agent", principalId: open!.id, status: "active", membershipRole: "member",
    });
    await ctx.db.insert(principalPermissionGrants).values({
      companyId: f.companyId, principalType: "agent", principalId: open!.id, permissionKey: "inbox:read", scope: null,
    });
    await svc.updatePermissions(open!.id, { canCreateAgents: false, canAssignTasks: true });
    expect(await grants(open!.id), "never restricted").toHaveLength(1);
    expect(await canRead(f, open!.id)).toBe(true);
    await svc.updatePermissions(open!.id, { ...lowTrust() });
    expect(await grants(open!.id), "restricting it does not retire").toHaveLength(1);
    expect(await retiredRows(f.companyId)).toEqual([]);
  });
});
