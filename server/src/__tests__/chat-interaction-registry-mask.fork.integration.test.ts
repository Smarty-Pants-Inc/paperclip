import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents,
  applyPendingMigrations,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  chatActions,
  chatConversations,
  chatEndpoints,
  chatPublications,
  companies,
  createDb,
  heartbeatRuns,
  issues,
  toolApplications,
  toolConnections,
} from "@paperclipai/db";
import type { ChatProvider } from "@paperclipai/shared";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { renderPublicationTransportText } from "../services/chat-publication-text-parts.js";
import { publicChatInteractionTaskUrl } from "../services/chat-interaction-publications.js";
import { OUTBOUND_FIELD_WITHHELD, OUTBOUND_TEXT_WITHHELD, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { describe } from "vitest";

const externalUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_CHAT_PUBLICATIONS_TEST_DATABASE_URL");
const embeddedPostgresSupport = externalUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

// An agent's interaction card is masked with its run's registered values in its display text only, and a card whose
// values cannot be read is withheld but keeps its interaction. Fixture: the chat interaction publication suite's bound
// task, reduced to the source run and one chat binding.
describeEmbeddedPostgres("an agent's chat card masked by its run's registry", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const previousPublicUrl = process.env.PAPERCLIP_PUBLIC_URL;

  beforeAll(async () => {
    process.env.PAPERCLIP_PUBLIC_URL = "https://paperclip.example";
    if (externalUrl) await applyPendingMigrations(externalUrl);
    else tempDb = await startEmbeddedPostgresTestDatabase("paperclip-chat-card-registry-mask-");
    db = createDb(externalUrl ?? tempDb!.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    if (previousPublicUrl === undefined) delete process.env.PAPERCLIP_PUBLIC_URL;
    else process.env.PAPERCLIP_PUBLIC_URL = previousPublicUrl;
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  async function seedBoundIssue(
      providers: ChatProvider[] = ["slack", "telegram"],
    ) {
      const companyId = randomUUID();
      const agentId = randomUUID();
      const issueId = randomUUID();
      await db.insert(companies).values({
        id: companyId,
        name: `Terminal chat ${companyId}`,
        issuePrefix: `TC${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
      });
      await db.insert(agents).values({
        id: agentId,
        companyId,
        name: "Native chat agent",
        role: "operator",
        status: "idle",
        adapterType: "paperclip_runner",
        adapterConfig: {},
        runtimeConfig: {},
        permissions: {},
      });
      await db.insert(issues).values({
        id: issueId,
        companyId,
        title: "Resolve the native provider card",
        status: "in_progress",
        priority: "medium",
        assigneeAgentId: agentId,
      });

      const endpointIds: Record<string, string> = {};
      for (const provider of providers) {
        const applicationId = randomUUID();
        const connectionId = randomUUID();
        const endpointId = randomUUID();
        endpointIds[provider] = endpointId;
        await db.insert(toolApplications).values({
          id: applicationId,
          companyId,
          applicationKey: `chat:${provider}:${endpointId}`,
          name: `${provider} ${endpointId}`,
          type: "chat",
          status: "active",
        });
        await db.insert(toolConnections).values({
          id: connectionId,
          companyId,
          applicationId,
          name: `${provider} channel`,
          uid: `chat-${provider}-${endpointId}`,
          connectionPurpose: "channel",
          transport: "chat_sdk",
          status: "active",
          enabled: true,
        });
        await db.insert(chatEndpoints).values({
          id: endpointId,
          companyId,
          connectionId,
          provider,
          publicId: randomUUID(),
          assignedAgentId: agentId,
          status: "active",
          capabilities: {
            threads: true,
            directMessages: true,
            nativeStreaming: false,
            messageEdits: true,
            messageDeletes: false,
            reactions: true,
            files: true,
            cards: true,
            actions: true,
            modals: provider !== "telegram",
            slashCommands: true,
            ephemeralMessages: provider === "slack",
            proactiveDirectMessages: true,
          },
        });
        await db.insert(chatConversations).values({
          companyId,
          endpointId,
          issueId,
          externalConversationId: `${provider}-conversation`,
          externalThreadId: `${provider}:thread:${issueId}`,
          externalLabel: `${provider} thread`,
          state: "active",
        });
      }
      return { agentId, companyId, endpointIds, issueId };
    }


  async function confirmationFromRun(fixture: Awaited<ReturnType<typeof seedBoundIssue>>, prompt: string,
    prepare: (runId: string) => Promise<void>,
    interactionInput?: Omit<Parameters<ReturnType<typeof issueThreadInteractionService>["create"]>[1], "sourceRunId">) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: fixture.companyId, agentId: fixture.agentId, status: "running",
      contextSnapshot: { issueId: fixture.issueId } });
    await prepare(runId);
    const interaction = await issueThreadInteractionService(db).create(
      { id: fixture.issueId, companyId: fixture.companyId },
      { ...(interactionInput ?? { kind: "request_confirmation", continuationPolicy: "wake_assignee", payload: { version: 1, prompt } }),
        sourceRunId: runId } as Parameters<ReturnType<typeof issueThreadInteractionService>["create"]>[1],
      { agentId: fixture.agentId, runId },
    );
    expect(interaction.sourceRunId).toBe(runId);
    const publications = await db.select().from(chatPublications).where(and(eq(chatPublications.companyId, fixture.companyId),
      eq(sql<string>`${chatPublications.payload}->>'interactionId'`, interaction.id)));
    return { interaction, publications };
  }

  // A short registered value can occur inside a button's id ("pcq:" starts each one): only the text people read is
  // masked, so each button still matches its action record.
  it("masks the card's text and keeps its buttons matching their actions", async () => {
    const fixture = await seedBoundIssue(["slack"]);
    const { interaction, publications } = await confirmationFromRun(fixture, "Use the code pcq: and continue?", async runId => {
      await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, "pcq:");
    });
    expect(publications).toHaveLength(1);
    const payload = publications[0]!.payload;
    expect(payload.interactionId).toBe(interaction.id);
    expect(JSON.stringify([payload.text, payload.card?.title, payload.card?.body])).not.toContain("pcq:");
    const buttons = (payload.card?.actions ?? []).flatMap(action => action.type === "callback" ? [action.actionId] : []);
    expect(buttons.length).toBeGreaterThan(0);
    const actions = await db.select({ providerActionId: chatActions.providerActionId }).from(chatActions)
      .where(eq(chatActions.companyId, fixture.companyId));
    for (const button of buttons) expect(actions.map(action => action.providerActionId)).toContain(button);
  });

  // A card cuts a long title or label to its limit. The value is masked before the cut, so the card never ends in the
  // first characters of a value.
  it("masks a value that a card's limit would cut in two", async () => {
    const fixture = await seedBoundIssue(["slack"]);
    const value = "synthetic-granted-secret-a7d4";
    // The title is cut at 160 characters: five of the value would be left.
    const prompt = `${"Review the rollout plan before we continue. ".repeat(4).slice(0, 154)} ${value} and continue?`;
    const { publications } = await confirmationFromRun(fixture, prompt, async runId => {
      await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, value);
    });
    expect(publications).toHaveLength(1);
    const shown = JSON.stringify(publications[0]!.payload);
    for (let size = 4; size <= value.length; size++) expect(shown).not.toContain(value.slice(0, size));
  });

  // The credential scan runs on the text as written: a registered word that is also a credential's label ("token") is
  // masked after it, so the unregistered credential that follows the label is masked too.
  it("masks a credential after a label that is itself a registered value", async () => {
    const fixture = await seedBoundIssue(["slack", "telegram"]);
    const { publications } = await confirmationFromRun(fixture, "Use token: orchidmint for the deploy?", async runId => {
      await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, "token");
    });
    expect(publications).toHaveLength(2);
    for (const publication of publications) expect(JSON.stringify(publication.payload)).not.toContain("orchidmint");
    await expectBoardOnly(fixture, publications);
  });

  // The reverse: a registered passphrase after a credential label. The label's scan masks only its first word; the
  // passphrase is still masked whole.
  it("masks a registered passphrase that follows a credential label", async () => {
    const fixture = await seedBoundIssue(["slack", "telegram"]);
    const { publications } = await confirmationFromRun(fixture, "Sign in with password: correct horse battery staple now?", async runId => {
      await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, "correct horse battery staple");
    });
    expect(publications).toHaveLength(2);
    for (const publication of publications) {
      const shown = JSON.stringify(publication.payload);
      for (const word of ["correct", "horse", "battery", "staple"]) expect(shown).not.toContain(word);
    }
    await expectBoardOnly(fixture, publications);
  });

  // A decision whose only question is withheld (both detectors found something in it) is never offered with
  // Accept and Reject: the card is a notice and a link, and the board's answer settles it and wakes the agent.
  it("sends a decision whose question is withheld as a link only, and settles it on the board's answer", async () => {
    const fixture = await seedBoundIssue(["slack", "telegram"]);
    const { interaction, publications } = await confirmationFromRun(fixture, "Deploy with token: orchidmint now?", async runId => {
      await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, "orchidmint");
    });
    expect(publications).toHaveLength(2);
    for (const publication of publications) {
      expect(JSON.stringify(publication.payload)).not.toContain("orchidmint");
      expect(publication.payload.interactionId).toBe(interaction.id);
    }
    await expectBoardOnly(fixture, publications);
    await issueThreadInteractionService(db).acceptInteraction(
      { id: fixture.issueId, companyId: fixture.companyId, projectId: null, goalId: null }, interaction.id, {}, { userId: "board-user" });
    const wakes = await db.select({ status: chatActions.status, payload: chatActions.payload }).from(chatActions)
      .where(and(eq(chatActions.kind, "interaction_wakeup"), eq(sql<string>`${chatActions.payload}->>'interactionId'`, interaction.id)));
    expect(wakes).toEqual([expect.objectContaining({ status: "issued",
      payload: expect.objectContaining({ agentId: fixture.agentId, interactionStatus: "accepted" }) })]);
  });

  // The other outcome: a value only one detector finds is masked in place, and the card keeps its buttons.
  it("keeps the buttons of a card in which only one detector found something", async () => {
    const fixture = await seedBoundIssue(["slack", "telegram"]);
    const { publications } = await confirmationFromRun(fixture, "Deploy with orchidmint now?", async runId => {
      await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, "orchidmint");
    });
    expect(publications).toHaveLength(2);
    for (const publication of publications) {
      expect(JSON.stringify(publication.payload)).not.toContain("orchidmint");
      expect(String(publication.payload.card?.title)).toContain("Deploy with");
      expect((publication.payload.card?.actions ?? []).filter(action => action.type === "callback").length).toBeGreaterThan(0);
    }
  });

  // A checkbox review's button label is cut to its limit: the value in it is masked before the cut.
  it("masks a value in a checkbox review's button label before the label is cut", async () => {
    const fixture = await seedBoundIssue(["slack"]);
    const value = "SYNTHk3y9q";
    const { publications } = await confirmationFromRun(fixture, "", async runId => {
      await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, value);
    }, { kind: "request_checkbox_confirmation", continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Pick the checks",
      options: [{ id: "lint", label: "Lint" }, { id: "test", label: "Tests" }], acceptLabel: `${"Save these checks now ".repeat(4).slice(0, 70)}${value}` } });
    expect(publications).toHaveLength(1);
    const shown = JSON.stringify(publications[0]!.payload);
    for (let size = 4; size <= value.length; size++) expect(shown).not.toContain(value.slice(0, size));
  });

  const taskUrl = (fixture: Awaited<ReturnType<typeof seedBoundIssue>>) => publicChatInteractionTaskUrl(fixture.issueId);

  // iMessage has no cards: it is sent the publication's text only, which must carry the task's link to answer there.
  it("sends a withheld decision to iMessage as text with the task's link, and no answer code", async () => {
    const fixture = await seedBoundIssue(["imessage-photon"]);
    const { interaction, publications } = await confirmationFromRun(fixture, "Deploy with token: orchidmint now?", async runId => {
      await createRunSecretRedactionRegistry(db).register(fixture.companyId, runId, "orchidmint");
    });
    expect(publications).toHaveLength(1);
    // The text the transport sends (`renderPublicationTransportText`, as the iMessage delivery sends it).
    const sent = renderPublicationTransportText(publications[0]!.payload);
    expect(sent).toContain(taskUrl(fixture));
    expect(sent).not.toContain("orchidmint");
    expect(sent).not.toMatch(/\/answer|\/accept|\/reject/i);
    expect(await db.select().from(chatActions).where(and(eq(chatActions.kind, "photon_interaction"),
      eq(sql<string>`${chatActions.payload}->>'interactionId'`, interaction.id)))).toEqual([]);
  });

  /** Each card is the withheld notice and a link to the task, with no buttons and no action issued for it. */
  async function expectBoardOnly(fixture: Awaited<ReturnType<typeof seedBoundIssue>>, publications: Array<typeof chatPublications.$inferSelect>) {
    for (const publication of publications) {
      const actions = publication.payload.card?.actions ?? [];
      expect(actions.filter(action => action.type === "callback")).toEqual([]);
      expect(actions).toEqual([expect.objectContaining({ type: "link" })]);
      expect(publication.payload.text).toBe(`${OUTBOUND_FIELD_WITHHELD}\n\nOpen the task in Paperclip: ${taskUrl(fixture)}`);
    }
    const issued = await db.select({ kind: chatActions.kind }).from(chatActions).where(eq(chatActions.companyId, fixture.companyId));
    expect(issued.filter(action => action.kind !== "interaction_wakeup")).toEqual([]);
  }

  // A card whose values cannot be read is withheld. It keeps its interaction and has no buttons, so the board's
  // answer still settles it and wakes the agent.
  it("withholds a card whose values cannot be read, and still wakes the agent on the board's answer", async () => {
    const fixture = await seedBoundIssue(["slack"]);
    const { interaction, publications } = await confirmationFromRun(fixture, "Ship the release?", async runId => {
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: fixture.issueId, paperclipSecretRedactions: [
        { fingerprintSha256: "0".repeat(64), material: { scheme: "unreadable" } },
      ] } }).where(eq(heartbeatRuns.id, runId));
    });
    expect(publications).toHaveLength(1);
    const payload = publications[0]!.payload;
    expect(payload.text).toBe(`${OUTBOUND_TEXT_WITHHELD}\n\nOpen the task in Paperclip: ${taskUrl(fixture)}`);
    expect(payload.interactionId).toBe(interaction.id);
    expect((payload.card?.actions ?? []).filter(action => action.type === "callback")).toEqual([]);
    expect(await db.select().from(chatActions).where(eq(chatActions.companyId, fixture.companyId))).toEqual([]);
    await db.update(chatPublications).set({ state: "published", providerMessageId: "provider-message" })
      .where(eq(chatPublications.id, publications[0]!.id));
    await issueThreadInteractionService(db).acceptInteraction(
      { id: fixture.issueId, companyId: fixture.companyId, projectId: null, goalId: null }, interaction.id, {}, { userId: "board-user" });
    const wakes = await db.select({ kind: chatActions.kind, status: chatActions.status, payload: chatActions.payload }).from(chatActions)
      .where(and(eq(chatActions.kind, "interaction_wakeup"), eq(sql<string>`${chatActions.payload}->>'interactionId'`, interaction.id)));
    expect(wakes).toEqual([expect.objectContaining({ kind: "interaction_wakeup", status: "issued",
      payload: expect.objectContaining({ agentId: fixture.agentId, interactionStatus: "accepted" }) })]);
  });
});
