export {};

import type { AgentApiKeyScope, ClientScopes } from "@paperclipai/shared";

declare global {
  namespace Express {
    interface Request {
      /** Private to authentication and call recording; not part of the authorization actor. */
      boardKeyName?: string;
      /** Records a company already checked by this request, never grants access. */
      noteBoardCallCompany?: (companyId: string, passed?: boolean) => void;
      /**
       * Before this request saves a membership of a company, or once it has found that membership. Only the
       * caller's own counts, which is meant if nobody is named.
       */
      noteBoardCallJoining?: (joining: { companyId: string; transactionId?: string; found?: string | null }, principalId?: string) => void;
      /** Delay company selection until background work settles, not the HTTP response. */
      holdBoardCall?: (work: Promise<void>) => void;
      actor: {
        type: "board" | "agent" | "none";
        userId?: string;
        userName?: string | null;
        userEmail?: string | null;
        agentId?: string;
        companyId?: string;
        companyIds?: string[];
        sessionId?: string | null;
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
