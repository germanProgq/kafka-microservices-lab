# Kafka microservices lab: implementation plan

## Decisions

| Area | Choice |
|---|---|
| Stack | TypeScript, Node 24 LTS, pnpm workspaces |
| HTTP / DB | Hono (+ Hono JSX for pages), Drizzle ORM + drizzle-kit migrations, zod validation |
| Kafka client | `@confluentinc/kafka-javascript` (librdkafka, KafkaJS-compatible API) |
| Kafka | `apache/kafka:4.4.0` pinned, 3 nodes, KRaft, combined broker+controller |
| Topics | 3 partitions, RF=3, `min.insync.replicas=2`, `retention.ms=604800000` |
| Storage | One Postgres 17 container, 4 databases: `person`, `job`, `cards`, `manage` |
| IDs | UUIDv7 for `personId` (Kafka key) and `eventId` |
| Publishing | Transactional outbox in Person / Job / Cards + relay loop |
| Consuming | Inbox table (`eventId` PK) in the same tx as the state change → manual offset commit |
| Cards | 8 digits, one card per person, manual duplicate → `CardRejected` |
| Profile status | `PersonCreated.data.hasJob`; per-section status `done / pending / none / rejected` |
| Crash sim (exp 5) | `POST /debug/crash-next` on Manage, mounted only when `DEBUG=1` |
| UI / docs language | Russian; identifiers and event names English |
| Runtime | Local Docker on Mac + VPS (same compose + override), Caddy :80 + basic auth |
| Repo | GitHub, `git pull && docker compose up -d --build` on VPS |
| Deliverables | Code, README + Mermaid diagram, `scripts/exp1..5.sh`, `EXPERIMENTS.md` draft |

Code rules: short human-like names (`person`, `msg`, `tx`, `relay`, not `personEntityDataObject`); no comments except on complex functions, and then a one-line Russian summary.

## Repo layout

```
mts/
  apps/
    person/   form page (GET /), POST /api/persons, outbox relay
    job/      consumes job.requests → job.events
    cards/    consumes card.requests → card.events
    manage/   consumes person/job/card.events, search page, profile API
  packages/
    kit/      kafka.ts (client, producer, consume loop), events.ts (zod schemas),
              outbox.ts (table + relay), inbox.ts, db.ts, env.ts
  infra/
    pg-init.sql        creates 4 databases
    Caddyfile
  scripts/
    topics.sh          creates topics (used by kafka-init container)
    seed.sh            POSTs N users to the same endpoint the form uses
    exp1.sh … exp5.sh
  compose.yml          kafka-1..3, kafka-init, postgres, 4 services, NO host ports
  compose.override.yml host ports for local dev (auto-loaded by `docker compose up`)
  compose.vps.yml      adds caddy :80 only; run with -f compose.yml -f compose.vps.yml
  Dockerfile           multi-stage, ARG APP, node:24-bookworm-slim (glibc for librdkafka)
  README.md  EXPERIMENTS.md  .env.example
```

## Events

Envelope (all topics, key = `personId`):

```json
{ "eventId": "0193…", "eventType": "PersonCreated", "personId": "0193…",
  "at": "2026-12-03T10:00:00Z", "data": { … } }
```

| Topic | eventType | data |
|---|---|---|
| person.events | PersonCreated | `fullName, age, gender, hasJob` |
| job.requests | JobAssignmentRequested | `position, salary?` (salary requires position; zod refine) |
| job.events | JobAssigned | `position, salary?` |
| card.requests | CardIssueRequested | `number?` (absent → generate) |
| card.events | CardIssued / CardRejected | `number` / `reason` |

Schemas are a zod discriminated union in `kit/events.ts`; every consumer parses with it. A message that fails validation is logged and its offset committed (poison-pill skip). Any other failure (PG down, etc.) is never skipped: the handler retries in place with backoff, then the process exits without committing, so Kafka redelivers. Moving past a failed offset would let the next commit silently skip it.

Logging: `pino` (JSON lines; exp 5 evidence comes from these). No `console.log`.

## Flow

1. `POST /api/persons` (zod-validated) → one tx: insert `persons`, insert outbox rows (PersonCreated, JobAssignmentRequested if position/salary given, CardIssueRequested) → `202 {personId}`.
2. Outbox relay (each producing service): every 200 ms `SELECT … FOR UPDATE SKIP LOCKED LIMIT 100` unsent rows → `producer.send` (acks=all, idempotent) → mark `sent_at`. At-least-once delivery; eventId is fixed at insert, so a resend keeps the same id.
3. Job / Cards consume (groups `job-group`, `cards-group`): one tx: insert inbox (`ON CONFLICT DO NOTHING`, skip if it exists), upsert result keyed by `person_id`, insert outbox result event → commit tx → `commitOffsets(offset+1)`.
4. Manage (group `manage-group`, 3 topics): one tx: inbox insert, partial upsert into `profiles` by `person_id` touching only its event's columns. Order doesn't matter: a JobAssigned that arrives before PersonCreated creates a stub row.
5. Status is computed on read: job = `done` if job data exists, `none` if `hasJob=false`, else `pending`; card = `done / rejected / pending`; person = `pending` until PersonCreated arrives.

Cards: `crypto.randomInt(10_000_000, 100_000_000)`, retried on unique violation (savepoint). A manual number that belongs to another person → CardRejected. If the person already has a card, the existing one is re-emitted.

## HTTP

- Person :3000: `GET /` form, `POST /api/persons`, `GET /health`
- Manage :3001 (basePath `/manage`): `GET /manage` search page, `GET /manage/api/profiles/:id`, `GET /manage/api/profiles?name=` (ILIKE, limit 20), `POST /manage/debug/crash-next` (DEBUG only)
- The profile page polls every 1 s while any section is `pending`.
- Caddy on the VPS: `/manage*` → manage, everything else → person, all behind basic auth.

## Kafka compose details

- `KAFKA_PROCESS_ROLES=broker,controller`, `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093`, shared `CLUSTER_ID`.
- Listeners: `PLAINTEXT://kafka-N:19092` (containers), `PLAINTEXT_HOST://localhost:{29092,39092,49092}` (Mac / services outside Docker), `CONTROLLER://:9093`.
- Internal topics too: `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3`, `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3`, `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2`. Without these, a stopped broker can kill the group coordinator in exp 4.
- `KAFKA_DEFAULT_REPLICATION_FACTOR=3`, `KAFKA_MIN_INSYNC_REPLICAS=2`, `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`, `KAFKA_HEAP_OPTS=-Xmx512m -Xms512m`.
- `kafka-init` runs `scripts/topics.sh` (`--if-not-exists`, configs as above) once all 3 brokers are healthy; services `depends_on: kafka-init: service_completed_successfully`.
- Services use bootstrap `kafka-1:19092,kafka-2:19092,kafka-3:19092`; `restart: unless-stopped` (exp 5 relies on it).
- Producer pins `partitioner: murmur2_random` (Java-compatible hash), so app and console producer put a key in the same partition (exp 1 + per-person order).
- Graceful shutdown: on SIGTERM, stop the relay, disconnect the consumer, flush the producer, close PG.

## Experiments (scripts + EXPERIMENTS.md answers in Russian)

1. `kafka-topics --describe`, console producer with `parse.key=true` (same key ×5), console consumer with `print.partition/print.key`, `kafka-get-offsets`.
2. 2 → 6 console consumers in `test-consumers` (3 idle with 3 partitions), plus another group; `kafka-consumer-groups --describe --members`.
3. `docker compose stop manage`, create users via `seed.sh`, check `manage-group` LAG, start, watch LAG → 0, SQL check of profiles.
4. Describe person.events, `docker compose stop kafka-1` (a leader), show leader change, ISR 2/3, produce/consume still works, `kafka-metadata-quorum --status`, restart, ISR back to 3.
5. `curl -X POST …/debug/crash-next`, create a user → Manage exits after the DB tx, before the commit → restarts → redelivery logged as `dup eventId, skipped` → SQL shows one row.

## Build order (each step runs before the next)

1. Kafka compose + topics.sh + verify `--describe`. Inside the 4.4.0 image, run `--help` on the console tools before writing exp scripts (flags changed across 4.x). Check that kafka-javascript has a prebuilt binary for Node 24 on linux-arm64 + linux-x64, and read its KafkaJS-migration notes (autoCommit/acks live in different places).
2. kit package (kafka, events, outbox, inbox, db).
3. Person + Manage end-to-end (PersonCreated only).
4. Job + Cards.
5. Pages (Hono JSX) + polling.
6. compose.vps.yml + Caddy; verify with `docker compose config` + an external port scan that only 22/80 are open (Docker-published ports bypass ufw). README (incl. JSON message examples), Mermaid diagram.
7. Experiment scripts + EXPERIMENTS.md.

## VPS to buy

- 4 vCPU, **8 GB RAM**, 50 GB SSD, x86_64, Ubuntu 24.04 LTS, public IPv4.
- Firewall: allow 22 and 80 only. Exp 5 on the VPS needs `DEBUG=1` in `.env` there.
- Send me: IP, SSH user, and confirm I may install Docker + Compose plugin.

## Open / flagged

- Tests: one vitest only, for the Manage merge/status logic (events in any order → same profile).
- Basic auth over plain HTTP on the bare IP: the password travels in cleartext. Acceptable for fake lab data only.
