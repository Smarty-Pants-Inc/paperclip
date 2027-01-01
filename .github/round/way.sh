#!/bin/bash
# way.sh <work folder>: small saves on a real server process: noticing a lost base, the database's guard, beside, the way back. Each round has a folder of its own,
# and its run records are saved and read back before anything goes.
umask 022; WORK=$1; for name in $(compgen -e | grep -E '^(GIT_|GH_|GITHUB_|PAPERCLIP_|PI_|AWS_)'); do unset "$name"; done; echo 1000 > /proc/self/oom_score_adj
export NODE_OPTIONS=--max-old-space-size=1200 PAPERCLIP_WORKSPACE_STREAM_UPLOAD=${STREAM:-off}
P=${P:?}; NAME=small-saves-$(date -u +%Y%m%dT%H%M%S); D=$P/$NAME; mkdir -p $D/home $D/work/first/copies; cd $D; exec > >(tee proof.log) 2>&1
R=${REPO:?}; OLD=${OLDREPO:?}; export PLAY_REPO=$R; echo "$(date -u) commit $(git -C $R rev-parse HEAD)"; git -C $R status --short; PG=pg-$NAME
sudo docker run -d --name $PG -e POSTGRES_PASSWORD=proof -e POSTGRES_DB=paperclip -p 127.0.0.1:55432:5432 postgres:17-alpine >/dev/null
$P/v/bin/moto_server -H 127.0.0.1 -p 55500 > moto.log 2>&1 & MOTO=$!
export DATABASE_URL=postgres://postgres:proof@127.0.0.1:55432/paperclip PAPERCLIP_HOME=$D/home PAPERCLIP_SECRETS_MASTER_KEY=$(head -c32 /dev/urandom | xxd -p -c64)
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test PAPERCLIP_STORAGE_PROVIDER=s3 PAPERCLIP_STORAGE_S3_BUCKET=proof PAPERCLIP_STORAGE_S3_REGION=us-east-1 PAPERCLIP_STORAGE_S3_ENDPOINT=http://127.0.0.1:55500 PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE=true
export PORT=53199 HOST=127.0.0.1 PAPERCLIP_DEPLOYMENT_MODE=authenticated PAPERCLIP_DEPLOYMENT_EXPOSURE=private PAPERCLIP_AUTH_DISABLE_SIGN_UP=false PAPERCLIP_BIND=loopback PAPERCLIP_PUBLIC_URL=http://127.0.0.1:53199 BETTER_AUTH_SECRET=$(head -c32 /dev/urandom | xxd -p -c64) PAPERCLIP_MIGRATION_AUTO_APPLY=true PAPERCLIP_MIGRATION_PROMPT=never SERVE_UI=false DO_NOT_TRACK=1 PAPERCLIP_TELEMETRY_DISABLED=1
export PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION=off X=PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_DELTA; export ${X}_REPOSITORIES='*'
API=http://127.0.0.1:53199/api
q() { sudo docker exec $PG psql -U postgres -d paperclip -At -F ' | ' -c "$1" 2>&1; }
for i in $(seq 60); do sudo docker exec $PG pg_isready -q -U postgres && curl -s -o /dev/null http://127.0.0.1:55500 && break; sleep 1; done; sleep 2
curl -s -X PUT http://127.0.0.1:55500/proof >/dev/null
save_records() { local to=$WORK/run-records/$NAME; mkdir -p $WORK/run-records; mkdir $to || return 1
  local counts="select (select count(*) from heartbeat_runs), (select count(*) from heartbeat_run_events), (select count(*) from activity_log), (select count(*) from execution_workspace_snapshots), (select count(*) from workspace_operations)"
  sudo docker exec $PG pg_dump -U postgres -Fc paperclip > $to/database.dump; local here=$(q "$counts")
  sudo docker exec $PG createdb -U postgres back && sudo docker exec -i $PG pg_restore -U postgres -d back < $to/database.dump
  local back=$(sudo docker exec $PG psql -U postgres -d back -At -F ' | ' -c "$counts")
  cp -a home $to/ && rm -rf $to/home/instances/default/secrets; cp -a server-*.log moto.log play.err $to/ 2>/dev/null
  echo "run records saved to run-records/$NAME: runs, events, activity, saves, operations = $here; read back = $back"; [ -n "$here" ] && [ "$here" = "$back" ]; }
finish() { exec > >(tee -a $D/proof.log) 2>&1; [ -n "$SRV" ] && kill $SRV 2>/dev/null; wait $SRV 2>/dev/null; if save_records; then sudo docker rm -fv $PG >/dev/null; else echo "NOT SAVED: the database stays in $PG"; fi; kill $MOTO; echo "end $1"; sleep 1; cp proof.log $WORK/run-records/$NAME/; exit $1; }
trap 'finish 1' USR1
start() { (cd $R/server && exec node --import tsx src/index.ts) > server-$1.log 2>&1 & SRV=$!
  for i in $(seq 240); do curl -sf $API/health >/dev/null && { echo "server up: ${X#PAPERCLIP_REMOTE_WORKSPACE_}=${!X}, own cleanup $PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION"; return 0; }; kill -0 $SRV 2>/dev/null || return 1; sleep 1; done; return 1; }
stop() { kill $SRV; wait $SRV 2>/dev/null; }
play() { local f=$1; shift; (cd $R/server && node --import tsx $P/play.mts $D/work/$f/state.json "$@" 2>>$D/play.err) | tee -a play.log | sed -n 's/^@@//p'; }
get() { python3 -c "import json,sys; v=json.loads(sys.argv[1]).get('$2'); print('' if v is None else v)" "$1"; }
turn() { local r=$(play "$@"); [ -z "$r" ] && { echo "  FAILED: $*" >&2; tail -20 $D/play.err >&2; kill -USR1 $$; exit 1; }; echo "  ${*:3}: $r" >&2; get "$r" save; }
open() { (cd $1/server && PLAY_REPO=$1 node --import tsx ${2:-$P}/open.mts $D/work/$3/copies 2>>$D/play.err) | sed -n 's/^@@/  /p'; }
# The server runs with its normal sign-in. A made-up user signs up, and every request over the API is his, with his session.
USER=test-user@example.invalid; PASS=$(head -c18 /dev/urandom | base64 | tr -d '/+=')
sign() { curl -s -o sign.json -w '%{http_code}' -c jar -X POST "$API/auth/sign-$1/email" -H "origin: http://127.0.0.1:$PORT" -H 'content-type: application/json' -d "{\"name\":\"TEST user\",\"email\":\"$USER\",\"password\":\"$PASS\"}"; }
api() { curl -s -b jar "$@"; }
task() { mkdir -p work/$1/copies; local i=$(get "$(play $1 issue $CO "TEST $1")" id); play $1 new $CO $i >/dev/null; echo $i > work/$1/issue; }
gone() { $P/v/bin/python - "$1" <<'PY'
import boto3,sys
boto3.client("s3",endpoint_url="http://127.0.0.1:55500",region_name="us-east-1").delete_object(Bucket="proof",Key=sys.argv[1])
PY
}
lost() { api "$API/companies/$CO/activity?limit=100" | python3 -c 'import json,sys; d=json.load(sys.stdin); d=d if isinstance(d,list) else d.get("items",d.get("activity",[])); r=[a["details"] for a in d if a["action"]=="workspace.snapshot_missing"]; print("  on record over the API:",len(r)); [print("   ",a["snapshotId"],"set aside:",a["setAside"]) for a in r]'; }
echo "== 0. a wrong value stops the start"; export $X=yes; start 0 && { echo "  it started"; finish 1; }; echo "  $(grep -aoh 'PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_DELTA must be[a-z, ]*' server-0.log | head -1)"
export $X=off; start 1 || { tail -20 server-1.log; finish 1; }
echo "  the test user signs up: $(sign up)"; CO=$(get "$(play first company $USER)" companyId); [ -z "$CO" ] && { head -c 300 sign.json; tail -5 play.err; finish 1; }
echo "  without his session: $(curl -s -o /dev/null -w '%{http_code}' $API/companies/$CO/activity), with it: $(api -o /dev/null -w '%{http_code}' $API/companies/$CO/activity)"; echo "company $CO"; export ${X}_COMPANIES=$CO
echo "== 1. on, where the server also deletes old saves itself"; stop; export $X=on PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION=on; start 2 || finish 1
echo "  log: $(grep -ac 'so their saves stay whole' server-2.log) line"; grep -a 'so their saves stay whole' server-2.log | sed 's/\x1b\[[0-9;]*m//g' | cut -c1-330
task cleaned; turn cleaned turn large >/dev/null; turn cleaned turn a.txt >/dev/null
echo "== 2. on"; stop; export PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION=off; start 3 || finish 1; echo "  log: $(grep -ac 'so their saves stay whole' server-3.log) lines"
task main; W=$(turn main turn large); S1=$(turn main turn one.txt); S2=$(turn main turn two.txt); turn main turn nothing >/dev/null
echo "  the database, asked to delete the base: $(q "update execution_workspace_snapshots set status='delete_requested' where id='$W'" | head -1)"
echo "  the same, straight to deleted: $(q "update execution_workspace_snapshots set status='deleted' where id='$W'" | head -1)"
I=$(cat work/main/issue); WS=$(python3 -c 'import json; print(json.load(open("work/main/state.json"))["workspaceId"])')
q "update issues set execution_workspace_id='$WS' where id='$I'" >/dev/null
echo "  Files over the API: $(api "$API/issues/$I/file-resources/list?workspace=execution&mode=all" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(sorted(i.get("relativePath",i.get("path","?")) for i in d.get("items",[])) or d)' | cut -c1-300)"
for f in one.txt large.bin; do echo "  $f over the API: $(api -o file.out -w '%{http_code}' "$API/issues/$I/file-resources/content?workspace=execution&path=$f") $(head -c 200 file.out | tr -d '\0' | cut -c1-120)"; done
echo "== 3. the base's file is gone, then a save with a change"; task change; B=$(turn change turn large); turn change turn one.txt >/dev/null; gone $(get "$(play change key $B)" key); turn change turn two.txt >/dev/null; turn change turn three.txt >/dev/null
echo "== 4. the same, then a save without a change"; task same; B=$(turn same turn large); turn same turn one.txt >/dev/null; gone $(get "$(play same key $B)" key); turn same turn nothing >/dev/null
lost; echo "  in the saving server's log: $(sed 's/\x1b\[[0-9;]*m//g' play.log | grep -ac 'The store no longer has the whole save') lines"
echo "== 5. off again: the way back"; stop; export $X=off; start 4 || finish 1; turn main turn nothing >/dev/null; turn main turn four.txt >/dev/null
echo "  a start from the last small save, with the setting off"; q "select 1" >/dev/null; mkdir -p work/back/copies; export $X=on; task back; turn back turn large >/dev/null; turn back turn five.txt >/dev/null; export $X=off; turn back turn six.txt new >/dev/null
echo "  every save from before, opened by this build"; open $R $P main; open $R $P back
echo "  the same, opened by the reader alone ($(git -C $OLD rev-parse --short HEAD))"; open $OLD $P main; open $OLD $P back
echo "== 6. beside, and the server compares by itself"; stop; export $X=beside PLAY_WAIT=1; start 5 || finish 1; task beside; turn beside turn large >/dev/null; for f in a b c nothing d; do turn beside turn $f >/dev/null; done
echo "  one question to the database:"; q "select coalesce(metadata->'besideResult'->>'result', metadata->'beside'->'compared'->>'result', 'not yet') as result, coalesce(metadata->'besideResult'->>'reason', metadata->'beside'->'compared'->>'reason') as reason, count(*), max((metadata->'beside'->>'heldMs')::int) as held_ms from execution_workspace_snapshots where metadata ?| array['beside','besideResult'] group by 1, 2" | sed 's/^/    /'
echo "  in the older reader's hands the same task starts from the whole save:"; open $OLD $P beside
q "select format, count(*), sum(byte_size) from execution_workspace_snapshots where status in ('committed','superseded') group by 1 order by 1" | sed 's/^/  /'
finish 0
