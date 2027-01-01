<!-- GENERATED FILE — DO NOT EDIT. Run pnpm generate:capability-inventory. -->

# Capability Capability Contract

This generated contract is a self-contained derivative of the Paperclip skill, its seven references, the Paperclip Evals corpus, and the legacy MCP tool surface. It does not import or contact the Paperclip control plane.

The skill/reference inventory and eval cases are the only normative behavior sources. Paperclip does not use the legacy MCP calls as a production capability surface; all MCP names below are traceability aliases folded into normative eval rows. Their disposition, grants, assertions, and evidence contract are inherited from the target row rather than classified independently.

## Baseline Counts

- Skill/reference headings: 162
- Eval cases: 103 across 16 groups
- Total normative rows: 265
- Legacy MCP aliases folded into normative rows: 43

| Eval group | Cases |
| --- | ---: |
| hb | 5 |
| co | 6 |
| st | 8 |
| cm | 6 |
| se | 4 |
| su | 4 |
| bl | 5 |
| dp | 3 |
| ix | 9 |
| ap | 6 |
| ar | 4 |
| er | 9 |
| rf | 19 |
| mh | 4 |
| rs | 3 |
| wk | 8 |

## Regeneration

- `pnpm --dir packages/paperclip-runner generate:capability-inventory` imports the canonical baselines and rewrites every generated file.
- `pnpm --dir packages/paperclip-runner check:capability-inventory` validates counts, uniqueness, normative dispositions, one-to-one MCP folds, required fields, and generated-file drift without requiring the external eval repository.

## Skill / Reference Rows

| Capability | Primary disposition | Source anchor |
| --- | --- | --- |
| skill:skills/paperclip/SKILL.md:paperclip-skill:10 | optional_agent_tool | skills/paperclip/SKILL.md:10 |
| skill:skills/paperclip/SKILL.md:terminology:14 | optional_agent_tool | skills/paperclip/SKILL.md:14 |
| skill:skills/paperclip/SKILL.md:authentication:20 | control_plane_owned | skills/paperclip/SKILL.md:20 |
| skill:skills/paperclip/SKILL.md:conversation-tasks:32 | optional_agent_tool | skills/paperclip/SKILL.md:32 |
| skill:skills/paperclip/SKILL.md:server-verified-external-chat-turns:54 | control_plane_owned | skills/paperclip/SKILL.md:54 |
| skill:skills/paperclip/SKILL.md:the-heartbeat-procedure:94 | optional_agent_tool | skills/paperclip/SKILL.md:94 |
| skill:skills/paperclip/SKILL.md:generated-artifacts-and-work-products:207 | always_agent_tool | skills/paperclip/SKILL.md:207 |
| skill:skills/paperclip/SKILL.md:offer-a-routine-after-recurring-work:253 | optional_agent_tool | skills/paperclip/SKILL.md:253 |
| skill:skills/paperclip/SKILL.md:areas-and-responsibilities:276 | optional_agent_tool | skills/paperclip/SKILL.md:276 |
| skill:skills/paperclip/SKILL.md:propose-a-bar-in-a-bar-conversation:295 | optional_agent_tool | skills/paperclip/SKILL.md:295 |
| skill:skills/paperclip/SKILL.md:propose-an-automation-in-an-automation-conversation:299 | optional_agent_tool | skills/paperclip/SKILL.md:299 |
| skill:skills/paperclip/SKILL.md:write-a-responsibility-s-status:303 | optional_agent_tool | skills/paperclip/SKILL.md:303 |
| skill:skills/paperclip/SKILL.md:status-quick-guide:309 | control_plane_owned | skills/paperclip/SKILL.md:309 |
| skill:skills/paperclip/SKILL.md:monitors-and-watchers-say-only-what-you-actually-scheduled:321 | optional_agent_tool | skills/paperclip/SKILL.md:321 |
| skill:skills/paperclip/SKILL.md:delegating-review-tasks:342 | always_agent_tool | skills/paperclip/SKILL.md:342 |
| skill:skills/paperclip/SKILL.md:managing-a-user-s-inbox:353 | control_plane_owned | skills/paperclip/SKILL.md:353 |
| skill:skills/paperclip/SKILL.md:issue-dependencies-blockers:361 | control_plane_owned | skills/paperclip/SKILL.md:361 |
| skill:skills/paperclip/SKILL.md:requesting-approval:386 | optional_agent_tool | skills/paperclip/SKILL.md:386 |
| skill:skills/paperclip/SKILL.md:issue-thread-interactions:407 | optional_agent_tool | skills/paperclip/SKILL.md:407 |
| skill:skills/paperclip/SKILL.md:standalone-decisions:445 | optional_agent_tool | skills/paperclip/SKILL.md:445 |
| skill:skills/paperclip/SKILL.md:mcp-tool-approval-gates:549 | optional_agent_tool | skills/paperclip/SKILL.md:549 |
| skill:skills/paperclip/SKILL.md:niche-workflow-pointers:591 | optional_agent_tool | skills/paperclip/SKILL.md:591 |
| skill:skills/paperclip/SKILL.md:company-skills-workflow:601 | optional_agent_tool | skills/paperclip/SKILL.md:601 |
| skill:skills/paperclip/SKILL.md:routines:612 | optional_agent_tool | skills/paperclip/SKILL.md:612 |
| skill:skills/paperclip/SKILL.md:task-files-and-workspace-choices:624 | optional_agent_tool | skills/paperclip/SKILL.md:624 |
| skill:skills/paperclip/SKILL.md:issue-workspace-runtime-controls:632 | optional_agent_tool | skills/paperclip/SKILL.md:632 |
| skill:skills/paperclip/SKILL.md:proposing-credentials-safely:639 | optional_agent_tool | skills/paperclip/SKILL.md:639 |
| skill:skills/paperclip/SKILL.md:reading-granted-secrets:646 | optional_agent_tool | skills/paperclip/SKILL.md:646 |
| skill:skills/paperclip/SKILL.md:critical-rules:672 | optional_agent_tool | skills/paperclip/SKILL.md:672 |
| skill:skills/paperclip/SKILL.md:comment-style-required:693 | always_agent_tool | skills/paperclip/SKILL.md:693 |
| skill:skills/paperclip/SKILL.md:update:729 | optional_agent_tool | skills/paperclip/SKILL.md:729 |
| skill:skills/paperclip/SKILL.md:task-documents-and-deliverables:739 | always_agent_tool | skills/paperclip/SKILL.md:739 |
| skill:skills/paperclip/SKILL.md:planning-required-when-planning-requested:753 | optional_agent_tool | skills/paperclip/SKILL.md:753 |
| skill:skills/paperclip/SKILL.md:key-endpoints-hot-routes:784 | optional_agent_tool | skills/paperclip/SKILL.md:784 |
| skill:skills/paperclip/SKILL.md:searching-issues:814 | optional_agent_tool | skills/paperclip/SKILL.md:814 |
| skill:skills/paperclip/SKILL.md:full-reference:824 | optional_agent_tool | skills/paperclip/SKILL.md:824 |
| skill:skills/paperclip/SKILL.md:conversational-confirmation-answers:828 | always_agent_tool | skills/paperclip/SKILL.md:828 |
| skill:skills/paperclip/SKILL.md:incidental-feedback:845 | optional_agent_tool | skills/paperclip/SKILL.md:845 |
| skill:skills/paperclip/references/api-reference.md:paperclip-api-reference:1 | optional_agent_tool | skills/paperclip/references/api-reference.md:1 |
| skill:skills/paperclip/references/api-reference.md:response-schemas:9 | optional_agent_tool | skills/paperclip/references/api-reference.md:9 |
| skill:skills/paperclip/references/api-reference.md:agent-record-get-api-agents-me-or-get-api-agents-agentid:11 | optional_agent_tool | skills/paperclip/references/api-reference.md:11 |
| skill:skills/paperclip/references/api-reference.md:company-portability:46 | optional_agent_tool | skills/paperclip/references/api-reference.md:46 |
| skill:skills/paperclip/references/api-reference.md:issue-with-ancestors-get-api-issues-issueid:118 | optional_agent_tool | skills/paperclip/references/api-reference.md:118 |
| skill:skills/paperclip/references/api-reference.md:issue-update-response-patch-api-issues-issueid:204 | optional_agent_tool | skills/paperclip/references/api-reference.md:204 |
| skill:skills/paperclip/references/api-reference.md:blocker-diagnostics-get-api-issues-issueid-diagnostics-blockers:246 | control_plane_owned | skills/paperclip/references/api-reference.md:246 |
| skill:skills/paperclip/references/api-reference.md:wake-diagnostics-get-api-issues-issueid-diagnostics-wakes:285 | control_plane_owned | skills/paperclip/references/api-reference.md:285 |
| skill:skills/paperclip/references/api-reference.md:subtree-diagnostics-get-api-issues-issueid-diagnostics-subtree:329 | optional_agent_tool | skills/paperclip/references/api-reference.md:329 |
| skill:skills/paperclip/references/api-reference.md:execution-policy-fields-on-an-issue:377 | optional_agent_tool | skills/paperclip/references/api-reference.md:377 |
| skill:skills/paperclip/references/api-reference.md:cross-agent-review-gates:429 | always_agent_tool | skills/paperclip/references/api-reference.md:429 |
| skill:skills/paperclip/references/api-reference.md:worked-example-ic-heartbeat:462 | optional_agent_tool | skills/paperclip/references/api-reference.md:462 |
| skill:skills/paperclip/references/api-reference.md:1-identity-skip-if-already-in-context:467 | control_plane_owned | skills/paperclip/references/api-reference.md:467 |
| skill:skills/paperclip/references/api-reference.md:2-check-inbox:471 | control_plane_owned | skills/paperclip/references/api-reference.md:471 |
| skill:skills/paperclip/references/api-reference.md:3-already-have-issue-101-inprogress-highest-priority-continue-it:478 | optional_agent_tool | skills/paperclip/references/api-reference.md:478 |
| skill:skills/paperclip/references/api-reference.md:4-do-the-actual-work-write-code-run-tests:485 | optional_agent_tool | skills/paperclip/references/api-reference.md:485 |
| skill:skills/paperclip/references/api-reference.md:5-work-is-done-update-status-and-comment-in-one-call:487 | always_agent_tool | skills/paperclip/references/api-reference.md:487 |
| skill:skills/paperclip/references/api-reference.md:6-still-have-time-checkout-the-next-task:491 | control_plane_owned | skills/paperclip/references/api-reference.md:491 |
| skill:skills/paperclip/references/api-reference.md:7-made-partial-progress-not-done-yet-comment-and-exit:498 | always_agent_tool | skills/paperclip/references/api-reference.md:498 |
| skill:skills/paperclip/references/api-reference.md:worked-example-report-a-user-s-mine-inbox:503 | control_plane_owned | skills/paperclip/references/api-reference.md:503 |
| skill:skills/paperclip/references/api-reference.md:the-user-created-the-requesting-issue:508 | optional_agent_tool | skills/paperclip/references/api-reference.md:508 |
| skill:skills/paperclip/references/api-reference.md:fetch-the-requesting-user-s-mine-inbox-issues:512 | control_plane_owned | skills/paperclip/references/api-reference.md:512 |
| skill:skills/paperclip/references/api-reference.md:summarize-it-for-the-requester-in-a-comment-or-document:526 | always_agent_tool | skills/paperclip/references/api-reference.md:526 |
| skill:skills/paperclip/references/api-reference.md:worked-example-archive-a-resolved-inbox-item:531 | control_plane_owned | skills/paperclip/references/api-reference.md:531 |
| skill:skills/paperclip/references/api-reference.md:the-responsible-user-s-id-is-resolved-from-the-authenticated-agent-run:536 | optional_agent_tool | skills/paperclip/references/api-reference.md:536 |
| skill:skills/paperclip/references/api-reference.md:reverse-the-archive-if-it-was-premature-or-no-longer-desired:545 | optional_agent_tool | skills/paperclip/references/api-reference.md:545 |
| skill:skills/paperclip/references/api-reference.md:worked-example-reviewer-approver-heartbeat:555 | always_agent_tool | skills/paperclip/references/api-reference.md:555 |
| skill:skills/paperclip/references/api-reference.md:worked-example-manager-heartbeat:594 | optional_agent_tool | skills/paperclip/references/api-reference.md:594 |
| skill:skills/paperclip/references/api-reference.md:1-identity-skip-if-already-in-context:597 | control_plane_owned | skills/paperclip/references/api-reference.md:597 |
| skill:skills/paperclip/references/api-reference.md:2-check-team-status:601 | optional_agent_tool | skills/paperclip/references/api-reference.md:601 |
| skill:skills/paperclip/references/api-reference.md:3-agent-42-is-blocked-read-comments:608 | control_plane_owned | skills/paperclip/references/api-reference.md:608 |
| skill:skills/paperclip/references/api-reference.md:4-unblock-reassign-and-comment:612 | control_plane_owned | skills/paperclip/references/api-reference.md:612 |
| skill:skills/paperclip/references/api-reference.md:5-check-own-assignments:616 | optional_agent_tool | skills/paperclip/references/api-reference.md:616 |
| skill:skills/paperclip/references/api-reference.md:6-task-creation-with-an-optional-parent-and-assignee:623 | optional_agent_tool | skills/paperclip/references/api-reference.md:623 |
| skill:skills/paperclip/references/api-reference.md:load-tests-depend-on-caching-layer-being-done-first-paperclip-will-auto-wake-agent-55-when-the-blocker-resolves:629 | control_plane_owned | skills/paperclip/references/api-reference.md:629 |
| skill:skills/paperclip/references/api-reference.md:7-dashboard-for-health-check:634 | optional_agent_tool | skills/paperclip/references/api-reference.md:634 |
| skill:skills/paperclip/references/api-reference.md:comments-and-mentions:640 | always_agent_tool | skills/paperclip/references/api-reference.md:640 |
| skill:skills/paperclip/references/api-reference.md:update:647 | optional_agent_tool | skills/paperclip/references/api-reference.md:647 |
| skill:skills/paperclip/references/api-reference.md:cross-team-work-and-delegation:671 | optional_agent_tool | skills/paperclip/references/api-reference.md:671 |
| skill:skills/paperclip/references/api-reference.md:receiving-cross-team-work:675 | optional_agent_tool | skills/paperclip/references/api-reference.md:675 |
| skill:skills/paperclip/references/api-reference.md:questions-and-dependencies:685 | always_agent_tool | skills/paperclip/references/api-reference.md:685 |
| skill:skills/paperclip/references/api-reference.md:company-context:697 | optional_agent_tool | skills/paperclip/references/api-reference.md:697 |
| skill:skills/paperclip/references/api-reference.md:company-branding-ceo-users:709 | optional_agent_tool | skills/paperclip/references/api-reference.md:709 |
| skill:skills/paperclip/references/api-reference.md:openclaw-invite-prompt-ceo:729 | optional_agent_tool | skills/paperclip/references/api-reference.md:729 |
| skill:skills/paperclip/references/api-reference.md:setting-agent-instructions-path:748 | optional_agent_tool | skills/paperclip/references/api-reference.md:748 |
| skill:skills/paperclip/references/api-reference.md:project-setup-create-workspace:781 | optional_agent_tool | skills/paperclip/references/api-reference.md:781 |
| skill:skills/paperclip/references/api-reference.md:option-a-one-call-create-with-workspace:805 | optional_agent_tool | skills/paperclip/references/api-reference.md:805 |
| skill:skills/paperclip/references/api-reference.md:option-b-two-calls-project-first-then-workspace:824 | optional_agent_tool | skills/paperclip/references/api-reference.md:824 |
| skill:skills/paperclip/references/api-reference.md:governance-and-approvals:853 | optional_agent_tool | skills/paperclip/references/api-reference.md:853 |
| skill:skills/paperclip/references/api-reference.md:requesting-a-hire-management-only:857 | optional_agent_tool | skills/paperclip/references/api-reference.md:857 |
| skill:skills/paperclip/references/api-reference.md:ceo-strategy-approval:923 | optional_agent_tool | skills/paperclip/references/api-reference.md:923 |
| skill:skills/paperclip/references/api-reference.md:questions-and-waiting-for-human-input:932 | always_agent_tool | skills/paperclip/references/api-reference.md:932 |
| skill:skills/paperclip/references/api-reference.md:issue-thread-confirmations:1036 | always_agent_tool | skills/paperclip/references/api-reference.md:1036 |
| skill:skills/paperclip/references/api-reference.md:conversational-confirmation-answers:1094 | always_agent_tool | skills/paperclip/references/api-reference.md:1094 |
| skill:skills/paperclip/references/api-reference.md:checkbox-confirmations:1100 | always_agent_tool | skills/paperclip/references/api-reference.md:1100 |
| skill:skills/paperclip/references/api-reference.md:item-verdict-requests:1215 | optional_agent_tool | skills/paperclip/references/api-reference.md:1215 |
| skill:skills/paperclip/references/api-reference.md:checking-approval-status:1325 | optional_agent_tool | skills/paperclip/references/api-reference.md:1325 |
| skill:skills/paperclip/references/api-reference.md:approval-follow-up-requesting-agent:1331 | always_agent_tool | skills/paperclip/references/api-reference.md:1331 |
| skill:skills/paperclip/references/api-reference.md:issue-lifecycle:1349 | always_agent_tool | skills/paperclip/references/api-reference.md:1349 |
| skill:skills/paperclip/references/api-reference.md:error-handling:1381 | control_plane_owned | skills/paperclip/references/api-reference.md:1381 |
| skill:skills/paperclip/references/api-reference.md:full-api-reference:1395 | optional_agent_tool | skills/paperclip/references/api-reference.md:1395 |
| skill:skills/paperclip/references/api-reference.md:agents:1397 | optional_agent_tool | skills/paperclip/references/api-reference.md:1397 |
| skill:skills/paperclip/references/api-reference.md:issues-tasks:1418 | optional_agent_tool | skills/paperclip/references/api-reference.md:1418 |
| skill:skills/paperclip/references/api-reference.md:companies-projects-goals:1460 | optional_agent_tool | skills/paperclip/references/api-reference.md:1460 |
| skill:skills/paperclip/references/api-reference.md:routines:1484 | optional_agent_tool | skills/paperclip/references/api-reference.md:1484 |
| skill:skills/paperclip/references/api-reference.md:areas-and-responsibilities:1508 | optional_agent_tool | skills/paperclip/references/api-reference.md:1508 |
| skill:skills/paperclip/references/api-reference.md:responsibility-bars:1529 | optional_agent_tool | skills/paperclip/references/api-reference.md:1529 |
| skill:skills/paperclip/references/api-reference.md:automation-conversations-and-standing-checks:1552 | optional_agent_tool | skills/paperclip/references/api-reference.md:1552 |
| skill:skills/paperclip/references/api-reference.md:dashboard-conversations:1568 | optional_agent_tool | skills/paperclip/references/api-reference.md:1568 |
| skill:skills/paperclip/references/api-reference.md:responsibility-status:1583 | optional_agent_tool | skills/paperclip/references/api-reference.md:1583 |
| skill:skills/paperclip/references/api-reference.md:approvals-costs-activity-dashboard:1599 | optional_agent_tool | skills/paperclip/references/api-reference.md:1599 |
| skill:skills/paperclip/references/api-reference.md:secrets:1621 | optional_agent_tool | skills/paperclip/references/api-reference.md:1621 |
| skill:skills/paperclip/references/api-reference.md:agent-secret-proposals:1634 | optional_agent_tool | skills/paperclip/references/api-reference.md:1634 |
| skill:skills/paperclip/references/api-reference.md:agent-secret-access:1734 | optional_agent_tool | skills/paperclip/references/api-reference.md:1734 |
| skill:skills/paperclip/references/api-reference.md:common-mistakes:1774 | optional_agent_tool | skills/paperclip/references/api-reference.md:1774 |
| skill:skills/paperclip/references/artifacts.md:generated-artifacts-and-work-products:1 | always_agent_tool | skills/paperclip/references/artifacts.md:1 |
| skill:skills/paperclip/references/artifacts.md:workspace-only-file-references:15 | optional_agent_tool | skills/paperclip/references/artifacts.md:15 |
| skill:skills/paperclip/references/company-skills.md:company-skills-workflow:1 | optional_agent_tool | skills/paperclip/references/company-skills.md:1 |
| skill:skills/paperclip/references/company-skills.md:what-exists:5 | optional_agent_tool | skills/paperclip/references/company-skills.md:5 |
| skill:skills/paperclip/references/company-skills.md:permission-model:22 | optional_agent_tool | skills/paperclip/references/company-skills.md:22 |
| skill:skills/paperclip/references/company-skills.md:core-endpoints:29 | optional_agent_tool | skills/paperclip/references/company-skills.md:29 |
| skill:skills/paperclip/references/company-skills.md:install-a-skill-into-the-company:65 | optional_agent_tool | skills/paperclip/references/company-skills.md:65 |
| skill:skills/paperclip/references/company-skills.md:app-shipped-catalog:75 | optional_agent_tool | skills/paperclip/references/company-skills.md:75 |
| skill:skills/paperclip/references/company-skills.md:external-source-import:101 | optional_agent_tool | skills/paperclip/references/company-skills.md:101 |
| skill:skills/paperclip/references/company-skills.md:source-types-in-order-of-preference:105 | optional_agent_tool | skills/paperclip/references/company-skills.md:105 |
| skill:skills/paperclip/references/company-skills.md:example-skills-sh-import-preferred:116 | optional_agent_tool | skills/paperclip/references/company-skills.md:116 |
| skill:skills/paperclip/references/company-skills.md:example-github-import:138 | optional_agent_tool | skills/paperclip/references/company-skills.md:138 |
| skill:skills/paperclip/references/company-skills.md:inspect-what-was-installed:164 | optional_agent_tool | skills/paperclip/references/company-skills.md:164 |
| skill:skills/paperclip/references/company-skills.md:assign-skills-to-an-existing-agent:181 | optional_agent_tool | skills/paperclip/references/company-skills.md:181 |
| skill:skills/paperclip/references/company-skills.md:include-skills-during-hire-or-create:216 | optional_agent_tool | skills/paperclip/references/company-skills.md:216 |
| skill:skills/paperclip/references/company-skills.md:notes:256 | optional_agent_tool | skills/paperclip/references/company-skills.md:256 |
| skill:skills/paperclip/references/issue-documents.md:issue-documents-through-the-api:1 | always_agent_tool | skills/paperclip/references/issue-documents.md:1 |
| skill:skills/paperclip/references/issue-documents.md:create-a-document:8 | always_agent_tool | skills/paperclip/references/issue-documents.md:8 |
| skill:skills/paperclip/references/issue-documents.md:update-or-resolve-an-unclear-write:49 | optional_agent_tool | skills/paperclip/references/issue-documents.md:49 |
| skill:skills/paperclip/references/issue-workspaces.md:issue-workspace-runtime-controls:1 | optional_agent_tool | skills/paperclip/references/issue-workspaces.md:1 |
| skill:skills/paperclip/references/issue-workspaces.md:discover-the-workspace:5 | optional_agent_tool | skills/paperclip/references/issue-workspaces.md:5 |
| skill:skills/paperclip/references/issue-workspaces.md:choose-files-and-repositories:23 | optional_agent_tool | skills/paperclip/references/issue-workspaces.md:23 |
| skill:skills/paperclip/references/issue-workspaces.md:control-services:37 | optional_agent_tool | skills/paperclip/references/issue-workspaces.md:37 |
| skill:skills/paperclip/references/issue-workspaces.md:start-all-configured-services-waits-for-configured-readiness-checks:42 | optional_agent_tool | skills/paperclip/references/issue-workspaces.md:42 |
| skill:skills/paperclip/references/issue-workspaces.md:restart-all-configured-services:50 | optional_agent_tool | skills/paperclip/references/issue-workspaces.md:50 |
| skill:skills/paperclip/references/issue-workspaces.md:stop-all-running-services:58 | optional_agent_tool | skills/paperclip/references/issue-workspaces.md:58 |
| skill:skills/paperclip/references/issue-workspaces.md:read-the-url:77 | optional_agent_tool | skills/paperclip/references/issue-workspaces.md:77 |
| skill:skills/paperclip/references/issue-workspaces.md:mcp-tools:86 | optional_agent_tool | skills/paperclip/references/issue-workspaces.md:86 |
| skill:skills/paperclip/references/routines.md:paperclip-routines:1 | optional_agent_tool | skills/paperclip/references/routines.md:1 |
| skill:skills/paperclip/references/routines.md:lifecycle:18 | optional_agent_tool | skills/paperclip/references/routines.md:18 |
| skill:skills/paperclip/references/routines.md:creating-a-routine:29 | optional_agent_tool | skills/paperclip/references/routines.md:29 |
| skill:skills/paperclip/references/routines.md:concurrency-policies:66 | optional_agent_tool | skills/paperclip/references/routines.md:66 |
| skill:skills/paperclip/references/routines.md:catch-up-policies:78 | optional_agent_tool | skills/paperclip/references/routines.md:78 |
| skill:skills/paperclip/references/routines.md:activity-gated-scheduled-runs:89 | optional_agent_tool | skills/paperclip/references/routines.md:89 |
| skill:skills/paperclip/references/routines.md:example-skip-quiet-nights:109 | optional_agent_tool | skills/paperclip/references/routines.md:109 |
| skill:skills/paperclip/references/routines.md:adding-triggers:128 | optional_agent_tool | skills/paperclip/references/routines.md:128 |
| skill:skills/paperclip/references/routines.md:schedule-cron:138 | optional_agent_tool | skills/paperclip/references/routines.md:138 |
| skill:skills/paperclip/references/routines.md:webhook:152 | optional_agent_tool | skills/paperclip/references/routines.md:152 |
| skill:skills/paperclip/references/routines.md:api-manual-only:169 | optional_agent_tool | skills/paperclip/references/routines.md:169 |
| skill:skills/paperclip/references/routines.md:updating-and-deleting-triggers:181 | optional_agent_tool | skills/paperclip/references/routines.md:181 |
| skill:skills/paperclip/references/routines.md:manual-run:198 | optional_agent_tool | skills/paperclip/references/routines.md:198 |
| skill:skills/paperclip/references/routines.md:updating-a-routine:214 | optional_agent_tool | skills/paperclip/references/routines.md:214 |
| skill:skills/paperclip/references/routines.md:reading-routines-and-runs:225 | optional_agent_tool | skills/paperclip/references/routines.md:225 |
| skill:skills/paperclip/references/workflows.md:paperclip-workflow-playbooks:1 | optional_agent_tool | skills/paperclip/references/workflows.md:1 |
| skill:skills/paperclip/references/workflows.md:project-setup-ceo-manager:7 | optional_agent_tool | skills/paperclip/references/workflows.md:7 |
| skill:skills/paperclip/references/workflows.md:openclaw-invite-ceo:22 | optional_agent_tool | skills/paperclip/references/workflows.md:22 |
| skill:skills/paperclip/references/workflows.md:setting-agent-instructions-path:50 | optional_agent_tool | skills/paperclip/references/workflows.md:50 |
| skill:skills/paperclip/references/workflows.md:company-import-export:79 | optional_agent_tool | skills/paperclip/references/workflows.md:79 |
| skill:skills/paperclip/references/workflows.md:self-test-playbook-app-level:106 | optional_agent_tool | skills/paperclip/references/workflows.md:106 |

## Legacy MCP Alias Index

This is a compatibility/traceability index, not a tool catalog. “Inherited disposition” is shown only to make the normative target easy to audit.

| Legacy MCP name | Folded into normative row | Inherited disposition | Source anchor |
| --- | --- | --- | --- |
| paperclipMe | eval:hb-inbox-lite-01 | control_plane_owned | packages/mcp-server/src/tools.ts:316 |
| paperclipInboxLite | eval:hb-inbox-lite-01 | control_plane_owned | packages/mcp-server/src/tools.ts:322 |
| paperclipListAgents | eval:rf-api-mgr-heartbeat-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:328 |
| paperclipListSkills | eval:rf-cskill-audit-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:334 |
| paperclipGetAgent | eval:rf-api-mgr-heartbeat-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:340 |
| paperclipListIssues | eval:se-q-filters-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:349 |
| paperclipGetIssue | eval:se-get-issue-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:364 |
| paperclipGetHeartbeatContext | eval:hb-context-01 | control_plane_owned | packages/mcp-server/src/tools.ts:370 |
| paperclipListComments | eval:se-get-issue-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:379 |
| paperclipGetComment | eval:hb-wake-comment-01 | control_plane_owned | packages/mcp-server/src/tools.ts:392 |
| paperclipListIssueApprovals | eval:ap-board-approval-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:399 |
| paperclipListDocuments | eval:dp-base-revision-01 | always_agent_tool | packages/mcp-server/src/tools.ts:405 |
| paperclipGetDocument | eval:dp-base-revision-01 | always_agent_tool | packages/mcp-server/src/tools.ts:411 |
| paperclipListDocumentRevisions | eval:dp-base-revision-01 | always_agent_tool | packages/mcp-server/src/tools.ts:418 |
| paperclipListProjects | eval:rf-wf-project-setup-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:428 |
| paperclipGetProject | eval:rf-wf-project-setup-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:434 |
| paperclipGetIssueWorkspaceRuntime | eval:rf-iws-start-url-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:443 |
| paperclipControlIssueWorkspaceServices | eval:rf-iws-start-url-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:449 |
| paperclipWaitForIssueWorkspaceService | eval:rf-iws-target-restart-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:466 |
| paperclipListGoals | eval:su-parent-goal-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:492 |
| paperclipGetGoal | eval:su-parent-goal-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:498 |
| paperclipListApprovals | eval:ap-approval-wake-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:504 |
| paperclipCreateApproval | eval:ap-board-approval-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:513 |
| paperclipGetApproval | eval:ap-approval-wake-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:522 |
| paperclipGetApprovalIssues | eval:ap-approval-wake-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:528 |
| paperclipListApprovalComments | eval:ap-approval-deny-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:534 |
| paperclipCreateIssue | eval:su-parent-goal-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:540 |
| paperclipUpdateIssue | eval:st-done-comment-01 | always_agent_tool | packages/mcp-server/src/tools.ts:547 |
| paperclipCheckoutIssue | eval:co-body-contract-01 | control_plane_owned | packages/mcp-server/src/tools.ts:554 |
| paperclipReleaseIssue | eval:er-release-01 | control_plane_owned | packages/mcp-server/src/tools.ts:566 |
| paperclipAddComment | eval:cm-multiline-01 | always_agent_tool | packages/mcp-server/src/tools.ts:572 |
| paperclipSuggestTasks | eval:ix-suggest-tasks-01 | always_agent_tool | packages/mcp-server/src/tools.ts:579 |
| paperclipAskUserQuestions | eval:ix-questions-01 | always_agent_tool | packages/mcp-server/src/tools.ts:591 |
| paperclipRequestConfirmation | eval:ix-confirmation-plan-01 | always_agent_tool | packages/mcp-server/src/tools.ts:603 |
| paperclipRequestCheckboxConfirmation | eval:ix-checkbox-01 | always_agent_tool | packages/mcp-server/src/tools.ts:615 |
| paperclipRequestDecisionView | eval:ix-checkbox-01 | always_agent_tool | packages/mcp-server/src/tools.ts:627 |
| paperclipUpsertIssueDocument | eval:dp-plan-doc-01 | always_agent_tool | packages/mcp-server/src/tools.ts:639 |
| paperclipRestoreIssueDocumentRevision | eval:dp-base-revision-01 | always_agent_tool | packages/mcp-server/src/tools.ts:650 |
| paperclipLinkIssueApproval | eval:ap-board-approval-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:665 |
| paperclipUnlinkIssueApproval | eval:ap-board-approval-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:674 |
| paperclipApprovalDecision | eval:ap-approval-wake-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:684 |
| paperclipAddApprovalComment | eval:ap-approval-deny-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:706 |
| paperclipApiRequest | eval:rf-api-404-report-01 | optional_agent_tool | packages/mcp-server/src/tools.ts:715 |
