#!/usr/bin/env bash
# Throwaway stores on a fresh hosted runner. See https://rclone.org/commands/rclone_serve_s3/.
set -euo pipefail
# Both ports lie below the range the system hands out by itself (32768 and up): 59000 was once taken already.
docker run -d --rm --name ci-s3-postgres -e POSTGRES_PASSWORD=ci -e POSTGRES_DB=paperclip_test -p 127.0.0.1:15432:5432 \
  postgres:17-alpine@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325
docker run -d --rm --name ci-s3-server -p 127.0.0.1:19000:8080 \
  rclone/rclone:1.76.1@sha256:62dae32d3bf7a5d665b6bdb184ae8a154f94a4ef3481de0172d9f25768166134 \
  serve s3 --auth-key "$AWS_ACCESS_KEY_ID,$AWS_SECRET_ACCESS_KEY" --addr :8080 /data
deadline=$((SECONDS + 120))
until docker exec ci-s3-postgres pg_isready -h 127.0.0.1 -U postgres -d paperclip_test >/dev/null 2>&1 && curl -s -o /dev/null http://127.0.0.1:19000/; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    docker logs ci-s3-postgres; docker logs ci-s3-server
    echo "::error title=S3-backed suites::Postgres or the S3 server did not answer within 120 s"
    exit 1
  fi
  sleep 1
done
