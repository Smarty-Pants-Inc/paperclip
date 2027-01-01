#!/bin/bash
# big.sh <work folder> <on|beside>: a folder of 5 GB on a real server process and a store that writes to disk. Each round has a folder of its own,
# and its run records are saved and read back before anything goes.
umask 022; WORK=$1; for name in $(compgen -e | grep -E '^(GIT_|GH_|GITHUB_|PAPERCLIP_|PI_|AWS_)'); do unset "$name"; done; echo 1000 > /proc/self/oom_score_adj
export NODE_OPTIONS=--max-old-space-size=1200 PAPERCLIP_WORKSPACE_STREAM_UPLOAD=${STREAM:-off}
P=${P:?}; NAME=big-$2-$(date -u +%Y%m%dT%H%M%S); D=$P/$NAME; mkdir -p $D/home $D/work/first/copies $D/tmp; cd $D; exec > >(tee proof.log) 2>&1
R=${REPO:?}; OLD=${OLDREPO:?}; export PLAY_REPO=$R; echo "$(date -u) commit $(git -C $R rev-parse HEAD)"; git -C $R status --short; PG=pg-$NAME
sudo docker run -d --name $PG -e POSTGRES_PASSWORD=proof -e POSTGRES_DB=paperclip -p 127.0.0.1:55432:5432 postgres:17-alpine >/dev/null
sudo docker run -d --name store-$NAME -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=testtesttest -p 127.0.0.1:55500:8333 chrislusf/seaweedfs server -s3 -dir=/data -volume.max=0 -master.volumeSizeLimitMB=2048 >/dev/null
export DATABASE_URL=postgres://postgres:proof@127.0.0.1:55432/paperclip PAPERCLIP_HOME=$D/home PAPERCLIP_SECRETS_MASTER_KEY=$(head -c32 /dev/urandom | xxd -p -c64)
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=testtesttest PAPERCLIP_STORAGE_PROVIDER=s3 PAPERCLIP_STORAGE_S3_BUCKET=proof PAPERCLIP_STORAGE_S3_REGION=us-east-1 PAPERCLIP_STORAGE_S3_ENDPOINT=http://127.0.0.1:55500 PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE=true
export PORT=53199 HOST=127.0.0.1 PAPERCLIP_DEPLOYMENT_MODE=authenticated PAPERCLIP_DEPLOYMENT_EXPOSURE=private PAPERCLIP_AUTH_DISABLE_SIGN_UP=false PAPERCLIP_BIND=loopback PAPERCLIP_PUBLIC_URL=http://127.0.0.1:53199 BETTER_AUTH_SECRET=$(head -c32 /dev/urandom | xxd -p -c64) PAPERCLIP_MIGRATION_AUTO_APPLY=true PAPERCLIP_MIGRATION_PROMPT=never SERVE_UI=false DO_NOT_TRACK=1 PAPERCLIP_TELEMETRY_DISABLED=1
export PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION=off X=PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_DELTA; export ${X}_REPOSITORIES='*'
API=http://127.0.0.1:53199/api
q() { sudo docker exec $PG psql -U postgres -d paperclip -At -F ' | ' -c "$1" 2>&1; }
for i in $(seq 60); do sudo docker exec $PG pg_isready -q -U postgres && curl -s -o /dev/null http://127.0.0.1:55500 && break; sleep 1; done; sleep 2
for i in $(seq 30); do $P/v/bin/python -c 'import boto3; boto3.client("s3",endpoint_url="http://127.0.0.1:55500",region_name="us-east-1").create_bucket(Bucket="proof")' 2>/dev/null && break; sleep 2; done; echo "store ready after $i tries"
save_records() { local to=$WORK/run-records/$NAME; mkdir -p $WORK/run-records; mkdir $to || return 1
  local counts="select (select count(*) from heartbeat_runs), (select count(*) from heartbeat_run_events), (select count(*) from activity_log), (select count(*) from execution_workspace_snapshots), (select count(*) from workspace_operations)"
  sudo docker exec $PG pg_dump -U postgres -Fc paperclip > $to/database.dump; local here=$(q "$counts")
  sudo docker exec $PG createdb -U postgres back && sudo docker exec -i $PG pg_restore -U postgres -d back < $to/database.dump
  local back=$(sudo docker exec $PG psql -U postgres -d back -At -F ' | ' -c "$counts")
  cp -a home $to/ && rm -rf $to/home/instances/default/secrets; cp -a server-*.log play.err $to/ 2>/dev/null
  echo "run records saved to run-records/$NAME: runs, events, activity, saves, operations = $here; read back = $back"; [ -n "$here" ] && [ "$here" = "$back" ]; }
finish() { exec > >(tee -a $D/proof.log) 2>&1; [ -n "$SRV" ] && kill $SRV 2>/dev/null; wait $SRV 2>/dev/null; if save_records; then sudo docker rm -fv $PG >/dev/null; else echo "NOT SAVED: the database stays in $PG"; fi; sudo docker rm -fv store-$NAME >/dev/null; rm -rf $D/work; echo "end $1"; sleep 1; cp proof.log $WORK/run-records/$NAME/; exit $1; }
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
export TMPDIR=$D/tmp PLAY_BIG=1 PLAY_WAIT=1 $X=$2; start 1 || { tail -20 server-1.log; finish 1; }
echo "  the test user signs up: $(sign up)"; CO=$(get "$(play first company $USER)" companyId); [ -z "$CO" ] && { tail -5 play.err; finish 1; }; export ${X}_COMPANIES=$CO
room() { echo "  $(df -BG --output=avail /home | tail -1 | tr -d ' ') free, the store has $(sudo docker exec store-$NAME du -sm /data | cut -f1) MB"; }
echo "== $2"; task big; turn big turn huge >/dev/null; room; turn big turn a.txt >/dev/null; room
if [ $2 = on ]; then turn big turn moves >/dev/null; turn big turn nothing >/dev/null
  rm -rf $(python3 -c 'import json; s=json.load(open("work/big/state.json")); print(s["boxes"][s["box"]])'); echo "  the old sandbox is gone. A start in a new one, and with the setting off the next save is whole:"; export $X=off; room; turn big turn b.txt new >/dev/null; room; fi
q "select coalesce(metadata->'besideResult'->>'result', metadata->'beside'->'compared'->>'result', 'not yet'), coalesce(metadata->'besideResult'->>'reason', metadata->'beside'->'compared'->>'reason'), coalesce(metadata->'beside'->>'heldMs', metadata->'besideResult'->>'heldMs') || ' ms held', metadata->'beside'->'compared'->>'seconds' || ' s compared', byte_size, metadata->'beside'->>'byteSize' from execution_workspace_snapshots order by created_at" | sed 's/^/  /'
echo "  left in the server's own scratch: $(ls tmp | grep -c compare)"
finish 0
