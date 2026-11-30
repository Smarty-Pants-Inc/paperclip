# Open a selected personal chat (Smarty extension)

`GET /api/companies/:companyId/chats/:agentRef/open`

Read-only aggregation for the selected agent-chat page. It does not create a
conversation, acknowledge reads, wake an agent, or load the navigation roster.
The existing GET chat and issue chat-bootstrap routes are unchanged.

```ts
import type { Agent, IssueChatBootstrapItem } from "@paperclipai/shared";
type ChatOpenAgent = Pick<Agent, "id" | "companyId" | "name" | "urlKey" | "adapterType">;
interface ChatOpenResponse {
  viewerUserId: string;
  agent: ChatOpenAgent;
  bootstrap: IssueChatBootstrapItem | null;
}
```

`viewerUserId` comes only from the authenticated board actor. The five agent
fields are public identity fields used by the existing conversation page; no
adapter/runtime configuration, metadata, keys or verification digests are sent.
A missing conversation returns `bootstrap: null`, exactly the draft state of
the existing GET chat, without creating it. For an existing conversation,
`bootstrap` is the existing single-issue bootstrap response, field for field,
using the conversation UUID as `ref`. It does not add chat read-state fields to
that existing payload. Successful responses use `Cache-Control: private, no-store`.

## Permissions and mounting

The endpoint uses the existing company/board-user checks and agent reference
resolver, the existing agent read guard, the current viewer's conversation
lookup, and both existing chat/issue bootstrap read guards. No break-glass
option is enabled. Existing missing/ambiguous-reference and access-denial
responses are preserved at their respective checks.

All new logic is in `server/src/routes/smarty-chat-open.ts`. The agent and issue
routers each register one stage of the same endpoint, passing their exact
lexical guard/bootstrap functions rather than copying authorization or reads.
Mount the existing routers in production order: `agentRoutes` before
`issueRoutes` (as already done by `app.ts`). Selected-agent state is local to
the HTTP response, never a shared registry. The implementation uses the existing
exported `agentService` and `issueService` reads and never calls create/ensure.
The unchanged bootstrap's inferred DB enum types are wider than its shared
wire unions, so the new boundary requires its existing keys and narrows to the
shared response type only when returning that unchanged payload.

## Page integration

Check company/viewer scope before cache seeding. Seed bootstrap keys with the
existing bootstrap cache helper before mounting the conversation surface; do
not seed the partial agent as a full agent detail record or fabricate a session.
The page's optional `adapterConfig` fallback is deliberately not supplied by
this read; any configuration UI must retain its separately authorized read.
Navigation, transcript/event hydration and newest-native-answer latency are
outside this endpoint's contract.

## Focused verification

From `server/` after installing workspace dependencies and building the plugin
SDK prerequisites:

```sh
pnpm exec vitest run src/__tests__/smarty-chat-open-routes.test.ts --maxWorkers=1 --retry=0
```

Uses embedded PostgreSQL and the real route modules, with no mocked reads. The
cells cover response parity with separate reads, company/agent/issue/actor
denials, null drafts, per-viewer isolation, terminated history and ambiguous or
missing references. A statement-level PostgreSQL barrier rejects mutations on
every public application table, including no-op writes, while read requests
must still succeed. Set `SMARTY_CHAT_OPEN_EVIDENCE_DIR` to an existing directory
to retain the exact aggregate response and the independently fetched expected
response as JSON. Installed-page behavior and owner-path latency need separate
page-side acceptance; these server cells do not prove either.
