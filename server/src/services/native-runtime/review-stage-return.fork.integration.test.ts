import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { and, eq, sql } from 'drizzle-orm';
import express from 'express';
import { once } from 'node:events';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns,
  issues, issueWorkProducts, principalPermissionGrants, projects, statusDecisions } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from '../../__tests__/helpers/embedded-postgres.js';
import { actorMiddleware } from '../../middleware/auth.js';
import { errorHandler } from '../../middleware/index.js';
import { agentRoutes } from '../../routes/agents.js';
import { issueRoutes } from '../../routes/issues.js';
import { configureAgentLifecycle } from '../agent-lifecycle.js';
import { createLifecycleDriver } from '../agent-lifecycle-driver.js';
import { createPluginWorkerManager } from '../plugin-worker-manager.js';
import { agentService } from '../agents.js';
import { boardAuthService } from '../board-auth.js';
import { createLocalDiskStorageProvider } from '../../storage/local-disk-provider.js';
import { createStorageService } from '../../storage/service.js';
import { heartbeatService } from '../heartbeat.js';
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from '../heartbeat/run-admission.js';
import { DELIVERY_QUEUES, subscribeDeliveryWork } from '../delivery-work-notifications.js';
import { createDeliveryWorkCoordinator } from '../delivery-work-coordinator.js';
import { finalizeNativeRun } from './native-run-finalizer.js';
import { PaperclipControlPlanePort } from './paperclip-control-plane-port.js';
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from '../../vendor/paperclip-runner/testing.js';

describe('board-filed low trust work returning to the configured checker', () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase('stage-return-');
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function finish(companyId:string, agentId:string, issueId:string, runId:string, tryClose?:()=>Promise<void>) {
    const contractId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID(), contractSha256 = `contract-${runId}`;
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: 'paperclip.completion-contract.v1', policyVersion: 'test', risk: 'standard',
      completionAuthority: 'server_arbiter', incompleteCriteriaPolicy: 'preserve_non_terminal',
      contractJson: { revision: 'standalone-v1', objective: 'Check the report', criteria: [{ id: 'objective', requirement: 'Check the report' }] },
      canonicalSha256: contractSha256, createdByActorType: 'system', createdByActorId: 'test' });
    await db.update(heartbeatRuns).set({ status:'running', runtimeMode:'native', nativeIssueId:issueId, startedAt:new Date(),
      completionContractId: contractId, completionContractSha256: contractSha256, nativeSessionId: sessionId,
      runnerInstanceId: runnerId }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId:runId, checkoutRunId:runId }).where(eq(issues.id,issueId));
    if (tryClose) await tryClose();
    const [verified] = await db.insert(issueWorkProducts).values({ companyId, issueId, type:'artifact', provider:'test',
      title:'Report check', status:'completed', reviewState:'approved' }).returning();
    const evidenceRef = `work_product:${verified!.id}`;
    const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim,
      criteria: [{ criterionId:'objective', status:'satisfied' as const, evidenceRefs:[evidenceRef] }] },
      evidence: [{ kind:'work_product' as const, ref:evidenceRef }],
      verification: [{commandOrCheck:'Report check', status:'passed' as const, artifactRef:evidenceRef}] };
    const identity = { companyId, agentId, issueId, runId };
    const port = new PaperclipControlPlanePort(db, { ...identity, sessionId, completionContractId:contractId,
      completionContractSha256:contractSha256, sourceInstanceId:runnerId, controlPlaneSourceInstanceId:randomUUID() });
    await port.openRun({ identity:{...identity,sessionId}, backendKind:'runner', sourceInstanceId:runnerId });
    await port.completeRun({ result, terminal:CONTROL_PLANE_CONFORMANCE_TERMINAL, callerResultId:randomUUID() });
    const finalize = () => finalizeNativeRun({ db, runId, workspaceFinalizeStatus:'succeeded', projectRunStatus:true });
    const finished = await finalize();
    console.log('FINAL', JSON.stringify({phase:finished.phase,code:finished.failureCode}));
    if (finished.phase === 'committed') await finalize();
    return finished;
  }

  for (const via of ['native','API']) for (const mode of ['active','none','paused','terminated','cap','wake-off','board-auth','agent-create','worker-api',...(via==='native'?['live-event']:[])]) {
    // Known RED (#28693): remove .fails when Resume delivers a paused checker's review.
    const check = mode === 'paused' ? it.fails : it;
    check(`${via} ${mode}`,async () => {
      const companyId=randomUUID(), userId=randomUUID(), worker=randomUUID(), checker=randomUUID(), projectId=randomUUID(), stageId=randomUUID();
      const label=`${via} ${mode}`;
      await db.insert(authUsers).values({id:userId,name:'Filer', email:`${userId}@example.invalid`, createdAt:new Date(),updatedAt:new Date()});
      await db.insert(companies).values({id:companyId,name:'Review return',issuePrefix:`R${companyId.slice(0,7)}`, defaultResponsibleUserId:userId, defaultDecisionOwnerUserId:userId});
      await db.insert(companyMemberships).values({companyId, principalType:'user',principalId:userId,status:'active',membershipRole:'owner'});
      if (mode==='paused') await db.insert(principalPermissionGrants).values({companyId,principalType:'user',principalId:userId,permissionKey:'agents:create'});
      await db.insert(projects).values({id:projectId,companyId,name:'Review queue'});
      const boundary={mode:'low_trust_review',companyId,projectIds:[projectId]};
      await db.insert(agents).values([{id:worker,companyId,name:'Worker',role:'engineer',adapterType:'paperclip_runner',status:'idle',
        permissions:{trustPreset:'low_trust_review',authorizationPolicy:{trustPreset:'low_trust_review',trustBoundary:boundary}}},
        {id:checker,companyId,name:'Checker',role:'engineer',adapterType:'process',adapterConfig:{command:'true'},status:'idle',lifecycleState:'ready',
          runtimeConfig:{heartbeat:{maxConcurrentRuns:1,wakeOnDemand:true}}}]);
      const key=await boardAuthService(db).createNamedBoardApiKey({userId,companyId,name:'Filer'});
      const app=express(); app.use(express.json()); app.use(actorMiddleware(db,{deploymentMode:'authenticated'}));
      app.use('/api',issueRoutes(db,createStorageService(createLocalDiskStorageProvider(join(tmpdir(),companyId)))),agentRoutes(db,{})); app.use(errorHandler);
      const server=app.listen(0,'127.0.0.1'); await once(server,'listening');
      const address=server.address(); if(!address || typeof address==='string') throw Error('missing local test port');
      const workerKey=await agentService(db).createApiKey(worker,'worker',{kind:'standard'},{responsibleUserId:userId});
      const api=async(method:string,path:string,payload:object,token=key.token,run?:string)=>{
        const response=await fetch(`http://127.0.0.1:${address.port}/api${path}`,{method,headers:{Authorization:`Bearer ${token}`,'Content-Type':'application/json',...(run?{'X-Paperclip-Run-Id':run}:{})},body:JSON.stringify(payload)});
        return {status:response.status,body:await response.json()};
      };
      const stage={id:stageId,type:'review',approvalsNeeded:1,participants:[{id:randomUUID(),type:'agent',agentId:checker}]};
      const executionPolicy={mode:'normal',commentRequired:true,stages:mode==='none'?[]:[stage],
        ...(mode==='board-auth'?{authorizationPolicy:{trustPreset:'low_trust_review',trustBoundary:boundary}}:{})};
      const heartbeat=heartbeatService(db);
      const errors:string[]=[];
      const coordinator=createDeliveryWorkCoordinator({owner:db,canRun:()=>true,canReconcile:()=>true,onError:e=>errors.push(String(e).slice(0,140))});
      const manager=mode==='paused'?createPluginWorkerManager():null;
      const lifecycle=manager?configureAgentLifecycle(db,createLifecycleDriver(db,manager)):null;
      const checkerState=async()=>(await db.select({status:agents.status,lifecycle:agents.lifecycleState}).from(agents).where(eq(agents.id,checker)))[0];
      let settlements=0;
      const unsubscribe=subscribeDeliveryWork(db,DELIVERY_QUEUES.nativeStatusWakeIntents,()=>{settlements++;});
      closeProcessRunAdmission();
      try {
        const created=await api('POST',`/companies/${companyId}/issues`,{title:'Check the report',projectId,
          status:'in_progress',assigneeAgentId:worker,...(mode==='none'?{}:{executionPolicy})},mode==='agent-create'?workerKey.token:key.token);
        console.log('CREATE',JSON.stringify({label,code:created.status,error:created.body?.error,details:created.body?.details,
          status:created.body?.status,auth:created.body?.executionPolicy?.authorizationPolicy?.trustPreset??null,stages:created.body?.executionPolicy?.stages?.length}));
        expect(created.status).toBe(201);
        const issueId=created.body.id;
        const task=async()=> (await db.select().from(issues).where(eq(issues.id,issueId)))[0]!;
        const initial=await task();
        if(mode==='agent-create') expect(initial.createdByAgentId).toBe(worker); else expect(initial.createdByUserId).toBe(userId);
        if(mode==='agent-create'||mode==='board-auth') expect(initial.executionPolicy?.authorizationPolicy).toMatchObject({trustPreset:'low_trust_review'});
        if(mode!=='none') expect(initial.executionPolicy?.stages).toMatchObject([stage]);
        const workerWake=async()=> (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId,companyId),eq(agentWakeupRequests.agentId,worker))))[0];
        await vi.waitFor(async()=>expect((await workerWake())?.runId).toBeTruthy(),{timeout:5000});
        const runId=(await workerWake())!.runId!;
        await heartbeat.drainActiveRunExecutions();
        const companyWakes=()=>db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId,companyId));
        const before=new Set((await companyWakes()).map(w=>w.id));
        if (mode==='paused') {
          const paused=await api('POST',`/agents/${checker}/pause`,{});
          console.log('PAUSE',JSON.stringify({label,code:paused.status,status:paused.body.status,error:paused.body.error}));
          expect(paused.status).toBe(200); expect(paused.body.status).toBe('paused');
          await lifecycle!.process(checker);
          expect((await checkerState()).status).toBe('paused');
        }
        if (mode==='terminated') await db.update(agents).set({status:mode}).where(eq(agents.id,checker));
        if (mode==='wake-off') await db.update(agents).set({runtimeConfig:{heartbeat:{wakeOnDemand:false}}}).where(eq(agents.id,checker));
        const occupier = mode==='cap' ? (await db.insert(heartbeatRuns).values({companyId,agentId:checker,invocationSource:'assignment',status:'running',startedAt:new Date()}).returning())[0] : null;
        const wakes=async()=>db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId,companyId),eq(agentWakeupRequests.agentId,checker)));
        const runs=async()=>db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId,companyId),eq(heartbeatRuns.agentId,checker),sql`${heartbeatRuns.contextSnapshot}->>'issueId'=${issueId}`));
        const snapshot=async(step:string)=>{
          const t=await task(), w=await wakes(),r=await runs();
          const status=(await db.select().from(statusDecisions).where(eq(statusDecisions.issueId,issueId))).map(d=>d.reasonCode);
          const newWakes=(await companyWakes()).filter(w=>!before.has(w.id));
          console.log('PROOF',JSON.stringify({label,step,settlements,newReasons:newWakes.map(w=>w.reason),status:t.status,checker:t.assigneeAgentId===checker,pending:t.executionState?.status,decision:status,
            wakes:w.map(a=>[a.reason,a.status,a.requestedByActorId==='native-status-committer'?'intent':a.requestedByActorType,!!a.runId,a.error?.slice(0,110)]),
            runs:r.map(a=>[a.status,a.contextSnapshot?.wakeReason,!!a.startedAt,a.errorCode]),errors:errors.slice(0,2)}));
        };
        if (via==='native') {
          const finished=await finish(companyId,worker,issueId,runId, mode==='live-event'?async()=>{
            // Pre-register both real workers before the decision commits. No manual sweep or dispatch.
            resetProcessRunAdmissionForTests();
            await heartbeat.registerDeferredReceiptWork(coordinator,()=>true).ready;
            await heartbeat.registerRunDispatchWork(coordinator,()=>true).ready;
            settlements=0;
          }:mode==='worker-api'?async()=>{
            const close=await api('PATCH',`/issues/${issueId}`,{status:'done'},workerKey.token,runId);
            console.log('CLOSE',JSON.stringify({label,code:close.status,reason:close.body.details?.code}));
            expect(close.status).toBe(409);
            expect((await task()).status).toBe('in_progress');
          }:undefined);
          await snapshot(mode==='live-event'?'after-finish':'before-dispatch');
          expect(finished.phase).toBe(mode==='terminated'?'retryable_failure':'committed');
          if(!['none','terminated','live-event','paused'].includes(mode)) expect(await wakes()).toMatchObject([{reason:'execution_review_requested',status:'queued',runId:null}]);
          if(mode!=='live-event') await heartbeat.registerDeferredReceiptWork(coordinator,()=>true).ready;
        } else {
          if(mode==='worker-api') {
            await db.update(heartbeatRuns).set({status:'running',startedAt:new Date(),runtimeMode:'legacy'}).where(eq(heartbeatRuns.id,runId));
            await db.update(issues).set({executionRunId:runId,checkoutRunId:runId}).where(eq(issues.id,issueId));
          }
          const change=await api('PATCH',`/issues/${issueId}`,{status:'done'},mode==='worker-api'?workerKey.token:key.token,mode==='worker-api'?runId:undefined);
          console.log('PATCH',JSON.stringify({label,code:change.status,error:change.body.error,status:change.body.status}));
          expect(change.status).toBe(mode==='terminated'?409:200);
        }
        await heartbeat.drainActiveRunExecutions();
        if (mode!=='none' && (await task()).status==='in_review' && mode!=='paused') {
          await vi.waitFor(async()=>{
            const ws=await wakes();
            expect(ws.some(w=>w.requestedByActorId!=='native-status-committer')).toBe(true);
            expect(ws.some(w=>w.status==='claimed'&&!w.runId)).toBe(false);
          },{timeout:5000});
        }
        await snapshot('dispatched');
        if (!['none','terminated'].includes(mode)) expect(await task()).toMatchObject({status:'in_review',assigneeAgentId:checker,
          executionState:{status:'pending',currentStageId:stageId,currentParticipant:{type:'agent',agentId:checker},returnAssignee:{type:'agent',agentId:worker}}});
        if (mode==='paused') {
          expect((await runs()).filter(run => run.startedAt)).toHaveLength(0);
          if (via === 'API') await heartbeat.registerDeferredReceiptWork(coordinator, () => true).ready;
          await heartbeat.registerRunDispatchWork(coordinator, () => true).ready;
          const resumed = await api('POST', `/agents/${checker}/resume`, {});
          expect(resumed.status).toBe(200);
          resetProcessRunAdmissionForTests();
          await lifecycle!.process(checker);
          expect((await checkerState()).lifecycle).toBe('ready');
          // Let outstanding intents settle on their real deadlines. One intent and
          // its delivery name one run, not two independent review requests.
          const reviewWakes = async () => (await wakes()).filter(w => w.reason === 'execution_review_requested');
          await vi.waitFor(async () => {
            const pending = (await reviewWakes()).filter(w => ['queued', 'claimed', 'deferred_issue_execution'].includes(w.status));
            expect(pending).toHaveLength(0);
          }, { timeout: 65_000, interval: 250 });
          await heartbeat.drainActiveRunExecutions();
          await snapshot('resumed');
          const starts = (await runs()).filter(r => r.contextSnapshot?.wakeReason === 'execution_review_requested' && r.startedAt);
          expect(starts, 'Resume must start exactly one review run').toHaveLength(1);
          const deliveries = (await reviewWakes()).filter(w => w.requestedByActorId !== 'native-status-committer' && w.runId);
          expect(deliveries).toMatchObject([{ runId: starts[0]!.id }]);
        } else if(mode==='terminated') {
          expect((await task()).status).toBe('in_progress'); expect(await wakes()).toHaveLength(0);
        } else if(mode==='wake-off') {
          expect(await runs()).toHaveLength(0); expect((await wakes()).every(w=>w.status==='skipped')).toBe(true);
        }
        if (mode==='live-event') {
          await vi.waitFor(async()=>expect((await runs()).some(r=>r.contextSnapshot?.wakeReason==='execution_review_requested'&&r.status==='succeeded')).toBe(true),{timeout:15000});
          await heartbeat.drainActiveRunExecutions();
          await snapshot('automatic');
        }
        if (mode==='active'||mode==='cap') {
          resetProcessRunAdmissionForTests();
          await heartbeat.resumeQueuedRunsForAgent(companyId,checker);
          await heartbeat.drainActiveRunExecutions();
          await snapshot('worker');
          if(occupier){
            expect(await runs()).toMatchObject([{status:'queued',startedAt:null}]);
            await db.update(heartbeatRuns).set({status:'succeeded',finishedAt:new Date()}).where(eq(heartbeatRuns.id,occupier.id));
            await heartbeat.resumeQueuedRunsForAgent(companyId,checker);
            await heartbeat.drainActiveRunExecutions();
            await snapshot('freed');
          }
        }
        if (['active','cap','board-auth','agent-create','worker-api','live-event'].includes(mode)) {
          expect(await task()).toMatchObject({assigneeAgentId:checker});
          expect((await wakes()).filter(w=>w.reason==='execution_review_requested' && w.requestedByActorId!=='native-status-committer')).toHaveLength(1);
          const reviews=(await runs()).filter(r=>r.contextSnapshot?.wakeReason==='execution_review_requested');
          expect(reviews).toHaveLength(1);
          expect(reviews[0].status).toBe(['active','cap','live-event'].includes(mode)?'succeeded':'queued');
          const stageWakes=(await wakes()).filter(w=>w.reason==='execution_review_requested');
          expect(stageWakes).toHaveLength(via==='native'?2:1);
          expect(stageWakes.every(w=>w.runId===reviews[0].id)).toBe(true);
          if (mode==='live-event') expect(settlements).toBeGreaterThan(0);
        } else if(mode==='none') {
          expect((await task()).status).toBe('done');
          expect((await companyWakes()).filter(w=>!before.has(w.id)).map(w=>w.reason)).toEqual([]);
        }
      } finally { unsubscribe(); server.close(); await coordinator.stop(); await lifecycle?.stop(); await manager?.stopAll();
        resetProcessRunAdmissionForTests(); await heartbeat.drainActiveRunExecutions(); }
    },90000);
  }
});
