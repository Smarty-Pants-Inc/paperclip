export {};

import type { AgentApiKeyScope, ClientScopes } from "@paperclipai/shared";
import type { RequestSignIn } from "../lib/request-attribution.js";

declare global {
  namespace Express {
    interface Request {
      actor: {
        type: "board" | "agent" | "none";
        userId?: string;
        userName?: string | null;
        userEmail?: string | null;
        agentId?: string;
        companyId?: string;
        companyIds?: string[];
        sessionId?: string | null;
        /** The person's sign-in this request came through, in words only. Saved beside the messages they write. */
        signIn?: RequestSignIn;
        memberships?: Array<{
          companyId: string;
          membershipRole?: string | null;
          status?: string;
        }>;
        onBehalfOfMemberships?: Array<{
          companyId: string;
          membershipRole?: string | null;
          status?: string;
        }>;
        isInstanceAdmin?: boolean;
        ignoreInstanceAdmin?: boolean;
        canManageExperimentalSettings?: boolean;
        /**
         * Paperclip staff in a Cloud workspace through an audited admin
         * support login. Such a session never reads or uses the workspace
         * owner's Google Workspace data.
         */
        supportSession?: boolean;
        keyId?: string;
        keyScope?: AgentApiKeyScope;
        keyCompanyId?: string | null;
        keyLockedProfile?: string | null;
        keyScopes?: ClientScopes | null;
        runId?: string;
        onBehalfOfUserId?: string | null;
        authorizingUserId?: string;
        identityContextId?: string | null;
        /** Fork: the link thread an agent's run works on, or null. See AuthorizationActor. */
        linkThreadId?: string | null;
        source?: "local_implicit" | "session" | "board_key" | "agent_key" | "agent_jwt" | "mcp_oauth" | "cloud_tenant" | "cloud_control" | "none";
      };
    }
  }
}
