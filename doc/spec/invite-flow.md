# Invite Flow State Map

Status: Current implementation map
Date: 2026-04-13

This document maps the current invite creation and acceptance states implemented in:

- `ui/src/pages/CompanyInvites.tsx`
- `ui/src/components/NewAgentDialog.tsx`
- `ui/src/pages/InviteLanding.tsx`
- `server/src/routes/access.ts`
- `server/src/lib/join-request-dedupe.ts`

## State Legend

- Invite state: `active`, `revoked`, `accepted`, `expired`
- Join request status: `pending_approval`, `approved`, `rejected`
- Claim secret state for agent joins: `available`, `consumed`, `expired`
- Invite type: `company_join` or `bootstrap_ceo`
- Join type: `human`, `agent`, or `both`

## Entity Lifecycle

```mermaid
flowchart TD
  Board[Board user on invite or add-agent screen]
  HumanInvite[Create human company invite]
  AgentInvite[Generate agent onboarding prompt]
  Active[Invite state: active]
  Revoked[Invite state: revoked]
  Expired[Invite state: expired]
  Accepted[Invite state: accepted]
  BootstrapDone[Bootstrap accepted<br/>no join request]
  HumanReuse{Matching human join request<br/>already exists for same user/email?}
  HumanPending[Legacy human join request<br/>pending_approval]
  HumanApproved[Join request<br/>approved]
  HumanRejected[Join request<br/>rejected]
  AgentPending[Agent join request<br/>pending_approval<br/>+ optional claim secret]
  AgentApproved[Agent join request<br/>approved]
  AgentRejected[Agent join request<br/>rejected]
  ClaimAvailable[Claim secret available]
  ClaimConsumed[Claim secret consumed]
  ClaimExpired[Claim secret expired]
  OpenClawReplay[Special replay path:<br/>accepted invite can be POSTed again<br/>for openclaw_gateway only]

  Board --> HumanInvite --> Active
  Board --> AgentInvite --> Active
  Active --> Revoked: revoke
  Active --> Expired: expiresAt passes

  Active --> BootstrapDone: bootstrap_ceo accept
  BootstrapDone --> Accepted

  Active --> HumanReuse: human accept
  HumanReuse --> HumanApproved: reuse existing pending/approved request<br/>ensure active membership
  HumanReuse --> HumanApproved: no reusable request<br/>create and approve request
  HumanPending --> HumanApproved: same invitee replays accepted invite<br/>or board approves legacy request
  HumanPending --> HumanRejected: board rejects
  HumanApproved --> Accepted

  Active --> AgentPending: agent accept
  AgentPending --> Accepted
  AgentPending --> AgentApproved: board approves
  AgentPending --> AgentRejected: board rejects
  AgentApproved --> ClaimAvailable: createdAgentId + claimSecretHash
  ClaimAvailable --> ClaimConsumed: POST claim-api-key succeeds
  ClaimAvailable --> ClaimExpired: secret expires

  Accepted --> OpenClawReplay
  OpenClawReplay --> AgentPending
  OpenClawReplay --> AgentApproved
```

## Board-Side Screen States

```mermaid
stateDiagram-v2
  [*] --> CompanySelection

  CompanySelection --> NoCompany: no company selected
  CompanySelection --> LoadingHistory: selectedCompanyId present
  LoadingHistory --> HistoryError: listInvites failed
  LoadingHistory --> Ready: listInvites succeeded

  state Ready {
    [*] --> EmptyHistory
    EmptyHistory --> PopulatedHistory: invites exist
    PopulatedHistory --> LoadingMore: View more
    LoadingMore --> PopulatedHistory: next page loaded

    PopulatedHistory --> RevokePending: Revoke active invite
    RevokePending --> PopulatedHistory: revoke succeeded
    RevokePending --> PopulatedHistory: revoke failed

    EmptyHistory --> CreatePending: Create invite
    PopulatedHistory --> CreatePending: Create invite
    CreatePending --> LatestInviteVisible: create succeeded
    CreatePending --> Ready: create failed
    LatestInviteVisible --> CopiedToast: clipboard copy succeeded
    LatestInviteVisible --> Ready: navigate away or refresh
  }

  CompanySelection --> AgentPromptReady: Add-agent modal prompt generator
  AgentPromptReady --> AgentPromptPending: Generate agent onboarding prompt
  AgentPromptPending --> AgentSnippetVisible: prompt generated
  AgentPromptPending --> AgentPromptReady: generation failed
```

## Invite Landing Screen States

```mermaid
stateDiagram-v2
  [*] --> TokenGate

  TokenGate --> InvalidToken: token missing
  TokenGate --> Loading: token present
  Loading --> InviteUnavailable: invite fetch failed or invite not returned
  Loading --> CheckingAccess: signed-in session and invite.companyId
  Loading --> InviteResolved: invite loaded without membership check
  Loading --> AcceptedInviteSummary: invite already consumed<br/>but linked join request still exists

  CheckingAccess --> RedirectToBoard: current user already belongs to company
  CheckingAccess --> InviteResolved: membership check finished and no join-request summary state is active
  CheckingAccess --> AcceptedInviteSummary: membership check finished and invite has joinRequestStatus

  state InviteResolved {
    [*] --> Branch
    Branch --> AgentForm: company_join + allowedJoinTypes=agent
    Branch --> InlineAuth: authenticated mode + no session + join is not agent-only
    Branch --> AcceptReady: bootstrap invite or human-ready session/local_trusted

    InlineAuth --> InlineAuth: toggle sign-up/sign-in
    InlineAuth --> InlineAuth: auth validation or auth error message
    InlineAuth --> RedirectToBoard: auth succeeded and company membership already exists
    InlineAuth --> AcceptPending: auth succeeded and invite still needs acceptance

    AgentForm --> AcceptPending: submit request
    AgentForm --> AgentForm: validation or accept error

    AcceptReady --> AcceptPending: Accept invite
    AcceptReady --> AcceptReady: accept error
  }

  AcceptPending --> BootstrapComplete: bootstrapAccepted=true
  AcceptPending --> RedirectToBoard: join status=approved
  AcceptPending --> PendingApprovalResult: join status=pending_approval
  AcceptPending --> RejectedResult: join status=rejected

  state AcceptedInviteSummary {
    [*] --> SummaryBranch
    SummaryBranch --> AcceptPending: human joinRequestStatus=pending_approval/approved<br/>and membership missing
    SummaryBranch --> PendingApprovalReload: agent joinRequestStatus=pending_approval
    SummaryBranch --> OpeningCompany: joinRequestStatus=approved<br/>and human invite user is now a member
    SummaryBranch --> RejectedReload: joinRequestStatus=rejected
    SummaryBranch --> ConsumedReload: approved agent invite or other consumed state
  }

  PendingApprovalResult --> PendingApprovalReload: reload after submit
  RejectedResult --> RejectedReload: reload after board rejects
  RedirectToBoard --> OpeningCompany: brief pre-navigation render when approved membership is detected
  OpeningCompany --> RedirectToBoard: navigate to board
```

## Sequence Diagrams

### Human Invite Creation And First Acceptance

```mermaid
sequenceDiagram
  autonumber
  actor Board as Board user
  participant Settings as Company Invites UI
  participant API as Access routes
  participant Invites as invites table
  actor Invitee as Invite recipient
  participant Landing as Invite landing UI
  participant Auth as Auth session
  participant Join as join_requests table
  participant Membership as company_memberships + grants

  Board->>Settings: Choose role and click Create invite
  Settings->>API: POST /api/companies/:companyId/invites
  API->>Invites: Insert active invite
  API-->>Settings: inviteUrl + metadata

  Invitee->>Landing: Open invite URL
  Landing->>API: GET /api/invites/:token
  API->>Invites: Load active invite
  API-->>Landing: Invite summary

  alt Authenticated mode and no session
    Landing->>Auth: Sign up or sign in
    Auth-->>Landing: Session established
  end

  Landing->>API: POST /api/invites/:token/accept (requestType=human)
  API->>Join: Look for reusable human join request
  alt Reusable pending or approved request exists
    API->>Invites: Mark invite accepted
    API->>Membership: Ensure active membership and role grants
    API->>Join: Mark join request approved if needed
    API-->>Landing: approved join request
  else No reusable request exists
    API->>Invites: Mark invite accepted
    API->>Join: Insert pending_approval join request
    API->>Membership: Ensure active membership and role grants
    API->>Join: Mark join request approved
    API-->>Landing: approved join request
  end
```

### Legacy Human Reload And Repair Path

```mermaid
sequenceDiagram
  autonumber
  actor Invitee as Invite recipient
  participant Landing as Invite landing UI
  participant API as Access routes
  participant Join as join_requests table
  participant Membership as company_memberships + grants

  Invitee->>Landing: Reload consumed invite URL
  Landing->>API: GET /api/invites/:token
  API->>Join: Load join request by inviteId
  API-->>Landing: joinRequestStatus + joinRequestType

  alt human joinRequestStatus = pending_approval or approved but membership missing
    Landing->>API: POST /api/invites/:token/accept (requestType=human)
    API->>Membership: Ensure active membership and role grants
    API->>Join: Mark join request approved if needed
    API-->>Landing: approved status
    Landing-->>Invitee: Opening company and redirect
  else joinRequestStatus = rejected
    Landing-->>Invitee: Show rejected error panel
  else agent invite or unavailable consumed state
    Landing-->>Invitee: Fall through to consumed/unavailable state
  end
```

### Agent Invite Approval, Claim, And Replay

```mermaid
sequenceDiagram
  autonumber
  actor Board as Board user
  participant AddAgent as Add agent modal
  participant API as Access routes
  participant Invites as invites table
  actor Gateway as External agent
  participant Join as join_requests table
  actor Approver as Company admin
  participant Agents as agents table
  participant Keys as agent_api_keys table

  Board->>AddAgent: Generate agent onboarding prompt
  AddAgent->>API: POST /api/companies/:companyId/invites (allowedJoinTypes=agent)
  API->>Invites: Insert active agent invite
  API-->>AddAgent: Prompt text + invite token

  Gateway->>API: POST /api/invites/:token/accept (agent, adapter-specific payload)
  API->>Invites: Mark invite accepted
  API->>Join: Insert pending_approval join request + claimSecretHash
  API-->>Gateway: requestId + claimSecret + claimApiKeyPath

  Approver->>API: POST /companies/:companyId/join-requests/:requestId/approve
  API->>Agents: Create agent + membership + grants
  API->>Join: Mark request approved and store createdAgentId

  Gateway->>API: POST /api/join-requests/:requestId/claim-api-key (claimSecret)
  API->>Keys: Create initial API key
  API->>Join: Mark claim secret consumed
  API-->>Gateway: Plaintext Paperclip API key

  opt Replay accepted invite for updated gateway defaults
    Gateway->>API: POST /api/invites/:token/accept again
    API->>Join: Reuse existing approved or pending request
    API->>Agents: Update approved agent adapter config when applicable
    API-->>Gateway: Updated join request payload
  end
```

## Notes

- `GET /api/invites/:token` treats `revoked` and `expired` invites as unavailable. Accepted invites remain resolvable when they already have a linked join request, and the summary now includes `joinRequestStatus` plus `joinRequestType`.
- Human acceptance consumes the invite, creates or reuses the matching human join request, immediately marks it `approved`, and ensures an active company membership with the invite's selected role/grants.
- The landing page has two layers of post-accept UI:
  - immediate mutation-result UI from `POST /api/invites/:token/accept`
  - reload-time summary UI from `GET /api/invites/:token` once the invite has already been consumed
- Reload behavior for accepted company invites is now status-sensitive:
  - human `pending_approval` or `approved` states replay acceptance for the same signed-in user/email so legacy consumed invites can repair missing membership
  - agent `pending_approval` re-renders the waiting-for-approval panel
  - `rejected` renders the "This join request was not approved." error panel
  - `approved` becomes a success path for human invites after membership is visible to the current session
- `GET /api/invites/:token/logo` still rejects accepted invites, so accepted-invite reload states may fall back to the generated company icon even though the summary payload still carries `companyLogoUrl`.
- Accepted-invite replay is supported for matching human invitees to repair/complete membership, and for `agent` requests with `adapterType=openclaw_gateway` when the existing join request is still `pending_approval` or already `approved`.
- `bootstrap_ceo` invites are one-time and do not create join requests.

## An invite that names the person's primary agent (fork)

An instance admin can hire a person's agent before that person has an account, and name it in the person's invite. When the person accepts, the agent becomes their primary agent in the same step. Nobody else takes a step after the invite is sent: accepting it is the person's consent.

- **Create.** `POST /api/companies/:companyId/invites` with `allowedJoinTypes: "human"` and `primaryAgentId`. The invite stores the agent in its own column `primary_agent_id`, and the admin in `primary_agent_named_by_user_id`. Only this route writes them. No other writer of invites sets them (a plugin's invite, a chat identity link, the bootstrap script), and a name in an invite's `defaultsPayload` is never read.
- **Who.** Only an instance admin may name an agent, the same rule as for setting another person's primary agent (403, `details.reason: deny_primary_agent_assignment`). An invite that names an agent must be for a person only (`primary_agent_needs_human_invite`).
- **Which agent.** The checks run in the invite's insert transaction, under the agent's row lock. Each refusal carries `details.code`:

  | Code | Status | When |
  | --- | --- | --- |
  | `primary_agent_not_in_company` | 422 | The agent is not an agent of this company |
  | `primary_agent_unavailable` | 422 | It is terminated, waiting for approval, or still held in setup |
  | `primary_agent_taken` | 409 | A member (active, suspended or pending) or an instance admin already has it as their primary agent |
  | `primary_agent_not_an_admin_hire` | 409 | It was not hired by an instance admin: a person's own hire, or an agent's |
  | `primary_agent_for_another_person` | 409 | Another open invite (not accepted, revoked or expired) names it |

- **Told before acceptance.** `GET /api/invites/:token` carries `primaryAgent: { id, name }` for an invite that names an agent (else `null`). When the agent still exists, the page names it, explains that only an instance admin can change it afterwards and waits for the person's click. If the agent was deleted before an unused link was opened, the signed-in page can accept automatically: no agent can be assigned.
- **Confirmed at acceptance.** `POST /api/invites/:token/accept` for such an invite needs `confirmPrimaryAgentId` equal to the named agent. Without it, or with another agent, the answer is 409 `primary_agent_confirmation_required` (with `details.primaryAgent`), and nothing is written: no membership, no binding, and the invite stays open.
- **One claim.** Only the human request that consumes an open invite can create or reuse a join request. For a named invite, only the accepting account's own request can be reused. An overlapping request from the same account gets the result without a second grant. Another account cannot claim the link. After use and until expiry, the live name is shown only to the account on the invite's own pending or approved request, or to an active claimant who can finish a missing decision (below). An email match is not enough. A saved decision also identifies the person who may read that result, even on a rejoin that reused an older request.
- **Trusted records.** The company activity endpoint rejects `join.requested` and `primary_agent.*` (403). Claims and decisions must identify the person as the user actor. A plugin can log a message with the same action, but its activity is not evidence of acceptance or a decision.
- **Plugins.** A plugin that lists or creates invites is not given `primaryAgentId` or `primaryAgentNamedByUserId`.
- **Accept.** After the membership and grants, the server binds the agent under the agent's row lock and then the person's preference lock, as the other primary agent writes do. The accept answer carries `primaryAgent: { bound, agentId, code, message }` when the invite names an agent.
  - **Bound:** the person's `primary-agent/me` reads the agent with `initialized: true`, and the person follows the agent. Activity `primary_agent.bound_from_invite` names the person as the actor, with `details: { inviteId, namedByUserId }`. A returning person who already has the named agent keeps it, follows it again, and gets the same record for this invite. Accepting the same used invite again adds nothing.
  - **Not bound:** the membership stands, and nothing else changes. Activity `primary_agent.invite_binding_refused` has `details: { inviteId, code }`. The codes are `person_has_primary_agent` (a primary agent the person already has is never replaced), `person_not_active_member` (the membership was archived or suspended before the binding took its locks), `primary_agent_namer_not_admin` (the person who named it is no longer an instance admin), `primary_agent_taken`, `primary_agent_unavailable` and `primary_agent_not_in_company`.
  - Like the other primary agent records, neither row names the agent. Deleting the named agent clears its ID but leaves the namer; the invite still records a refusal (`primary_agent_not_in_company`).
  - The first decision recorded for this company, person and invite is final. Rejoining through that link cannot retry a refusal or restore a former assignment (`primary_agent_binding_ended`). An eligible agent the person still has is kept even if the namer is no longer an admin.
  - The page shows a refusal or missing confirmation from an older server until the person chooses **Open Paperclip**. After an acceptance error the page reads the link and the signed-in person's organization list again without blocking retry. On a plain rejoin the list can be the only sign that access was restored. A failed read other than 404 does not make the link unavailable. If the result is unknown, the page explains what another click can do. Whenever the click can set the agent, the offer and the admin-only change rule appear beside the button. A confirmed assignment replaces the error. A signed-in read includes the person's recorded `primaryAgentDecision`; an existing member's 409 retry carries it as `primaryAgent`. A recorded refusal survives reload and describes the earlier decision, not today's circumstances.
  - An instance admin's existing primary is taken even without a company membership. This check applies to both creation and acceptance. To invite a former member who is an instance admin back with the same primary, use a plain invite.
- **Interrupted acceptance.** Human acceptances take their locks in one order: the invite's claim, the person (only for an invite that names an agent), the join request, the membership, the grants. An acceptance that reuses a request locks it before it writes the membership. The claim, membership, grants and request approval commit together on a fresh human acceptance. **Finish invite** works only until the invite expires, 72 hours after creation. After that, the link returns 404 and an instance admin can set the agent manually. Until then, if no decision was recorded, an active member with their own pending or approved request can finish just that decision (`canFinishPrimaryAgent`), confirming the agent again without reapplying the invite's grants. Manual approval does not consent for the person. On a rejoin that reused an older request, the approved request and the `join.requested` entry identifying this company, account and invite also let an active member finish. This never grants access or changes a role. If an older server recorded neither the invite ID on the claim nor a decision, an instance admin can set the agent by hand.
- **Used links.** A signed-in person's read of a used human link reports whether their own pending or approved request is directly linked to the invite (`canReplayHumanInvite`). This does not guarantee another acceptance: an active member with a recorded decision gets 409. Without a direct request, a former member who cannot rejoin sees **Invite used** and can ask an admin for a new link. A rejected request or an approved agent request still shows **Invite not available**. A stored decision does not confer access. The local board already sees the company and is not offered assignment on the page.
- **Later.** The person's primary agent then changes only as any other one does: only an instance admin sets another.
