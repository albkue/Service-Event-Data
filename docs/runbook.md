# Operations Runbook — Service-Event Data Platform

## 1. MongoDB Replica Set Failover Drill (FR-14)

### Objective
Verify that stepping down or stopping the current `rs0` primary elects a new primary automatically, FastAPI resumes writes without restart, and Debezium CDC resumes change-stream capture without losing events.

### Procedure
1. **Verify baseline replica set health**:
   ```bash
   make mongo-status
   ```
   Confirm `mongo1` is `PRIMARY` and `mongo2`, `mongo3` are `SECONDARY` (`health: 1`).
2. **Start continuous synthetic traffic via FastAPI** (in Terminal A):
   ```bash
   python -m services.generator --mode api --count 500 --rate 10 --start-seq 900000
   ```
3. **Trigger controlled primary step-down** (in Terminal B):
   ```bash
   docker compose exec mongo1 mongosh -u admin -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin --eval "rs.stepDown(60)"
   ```
   *(Or simulate a hard crash: `docker stop sedp-mongo1`)*
4. **Observe automatic election** (typically 5–12 seconds):
   ```bash
   make mongo-status
   ```
   Confirm `mongo2` or `mongo3` has transitioned to `PRIMARY`.
5. **Verify API readiness & CDC continuity**:
   - `curl http://localhost:8000/ready` returns `{"status":"ready","mongo":{"ok":true,"replica_set":"rs0","is_primary":true}}`.
   - `curl http://localhost:8083/connectors/mongodb-roadside-ops/status` shows `connector.state == "RUNNING"`.
6. **Restore stepped-down/stopped node**:
   ```bash
   docker start sedp-mongo1
   make mongo-status
   ```
   Confirm `mongo1` rejoins and catches up via oplog sync.

---

## 2. Backup & Clean Restore Verification (FR-13)

### Take a Point-in-Time Backup
```bash
make backup
```
Creates `./backups/roadside_ops_<timestamp>.archive.gz` using `mongodump --oplog --gzip`.

### Restore & Verify on a Clean Temporary Instance
```bash
docker run -d --name sedp-mongo-restore-test -p 27020:27017 \
  -e MONGO_INITDB_ROOT_USERNAME=admin \
  -e MONGO_INITDB_ROOT_PASSWORD=change_me_root_password \
  mongo:7.0.14

bash infra/scripts/restore_mongo.sh ./backups/roadside_ops_<timestamp>.archive.gz \
  "mongodb://admin:change_me_root_password@localhost:27020/?authSource=admin"

docker rm -f sedp-mongo-restore-test
```
Compare collection counts printed by `restore_mongo.sh` against the source `roadside_ops` database.

---

## 3. Dead-Letter Topic (DLQ) Inspection & Triage (FR-11)

Malformed CDC events are routed to `ops.dlq.<collection>` (never dropped). Inspect DLQ messages:
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic ops.dlq.service_requests \
  --from-beginning --max-messages 20
```
Each payload includes `error_reason`, `source_topic`, `kafka_partition`, `kafka_offset`, and `raw_payload`.

---

## 4. Airflow Backfill & Quality Gate Failure Recovery (FR-9, FR-10)

If `quality_gate_gold` fails:
1. Downstream `load_gold_to_postgres`, `dbt_run`, and `dbt_test` are automatically blocked.
2. Inspect the JSON report in the `quality_gate_gold` task logs to identify the failing expectation (`null`, `duplicate`, `out-of-range`, or `invalid_status`).
3. Fix the upstream transformation/source issue, then idempotently backfill the affected date range:
   ```bash
   docker compose exec airflow airflow dags backfill \
     -s 2026-12-01 -e 2026-12-17 daily_lakehouse_warehouse
   ```
