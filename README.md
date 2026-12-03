# Микросервисы на Apache Kafka: регистрация пользователей

Четыре сервиса (Person, Job, Cards, Manage) обмениваются данными только через Kafka 4.4 (3 брокера, KRaft).
Person принимает форму, Job и Cards обрабатывают запросы, Manage собирает сводный профиль.
Результаты экспериментов описаны в [EXPERIMENTS.md](EXPERIMENTS.md), сырые логи лежат в [results/](results/).

## Архитектура

```mermaid
flowchart LR
  browser([Браузер])
  browser -- "POST /api/persons" --> person
  browser -- "GET /manage, /manage/api/profiles" --> manage

  subgraph kafka["Kafka 4.4, KRaft: kafka-1, kafka-2, kafka-3 (broker + controller)"]
    pe[[person.events]]
    jr[[job.requests]]
    je[[job.events]]
    cr[[card.requests]]
    ce[[card.events]]
  end

  person["Person :3000<br/>форма, outbox relay"] -- PersonCreated --> pe
  person -- JobAssignmentRequested --> jr
  person -- CardIssueRequested --> cr
  jr -- "job-group" --> job["Job"]
  job -- JobAssigned --> je
  cr -- "cards-group" --> cards["Cards"]
  cards -- "CardIssued / CardRejected" --> ce
  pe -- "manage-group" --> manage["Manage :3001<br/>поиск, профиль"]
  je -- "manage-group" --> manage
  ce -- "manage-group" --> manage

  person --- dbp[("PG: person<br/>persons, outbox")]
  job --- dbj[("PG: job<br/>jobs, inbox, outbox")]
  cards --- dbc[("PG: cards<br/>cards, inbox, outbox")]
  manage --- dbm[("PG: manage<br/>profiles, inbox")]
```

Все топики: 3 партиции, `replication.factor=3`, `min.insync.replicas=2`, `retention.ms=604800000` (7 дней).
Ключ каждого сообщения — `personId`, поэтому все события одного человека попадают в одну партицию топика.
Хранилище: один контейнер PostgreSQL 17 с четырьмя базами, у каждого сервиса своя.

## Стек

TypeScript, Node 24, pnpm workspaces; Hono (HTTP и страницы на Hono JSX); Drizzle ORM и миграции drizzle-kit; zod; pino;
`@confluentinc/kafka-javascript` (librdkafka с API, совместимым с KafkaJS).

| Путь | Что там |
|---|---|
| `apps/person` | форма регистрации, `POST /api/persons`, outbox relay |
| `apps/job` | consumer `job.requests` → `job.events` |
| `apps/cards` | consumer `card.requests` → `card.events` |
| `apps/manage` | consumer `person/job/card.events`, страница поиска, API профилей |
| `packages/kit` | общий код: Kafka, схемы событий, outbox, inbox, БД, env, логи |
| `scripts/` | `topics.sh`, `seed.sh`, `exp1.sh` … `exp5.sh` |
| `infra/` | `pg-init.sql` (4 базы), `Caddyfile` (для VPS) |

## Где producer, consumer и offsets

- **Producer**: `makeProducer` в [packages/kit/src/kafka.ts](packages/kit/src/kafka.ts): `acks=-1` (all), `idempotent: true`, `partitioner: murmur2_random` (тот же хеш ключа, что в Java-клиенте и консольных утилитах).
- **Публикация через outbox**: сервис в одной транзакции БД пишет свои данные и события в таблицу `outbox`. `startRelay` в [packages/kit/src/outbox.ts](packages/kit/src/outbox.ts) каждые 200 мс берёт неотправленные строки (`FOR UPDATE SKIP LOCKED`), отправляет их в Kafka и помечает `sent_at`. Событие не теряется, даже если Kafka недоступна в момент запроса; `eventId` задаётся при вставке, поэтому повторная отправка несёт тот же id.
- **Consumer**: `consume` в [packages/kit/src/kafka.ts](packages/kit/src/kafka.ts): `autoCommit: false` (то есть `enable.auto.commit=false`), `fromBeginning: true` (`auto.offset.reset=earliest`). Каждое сообщение проверяется zod-схемой и обрабатывается, после чего вызывается `commitOffsets(offset + 1)`.
- **Защита от дублей**: `handleOnce` в [packages/kit/src/inbox.ts](packages/kit/src/inbox.ts) в одной транзакции вставляет `eventId` в таблицу `inbox` (`ON CONFLICT DO NOTHING`) и меняет состояние. Если `eventId` уже есть, обработка пропускается с логом `dup eventId, skipped`.
- **Ошибки**: невалидное сообщение логируется (`invalid message, skipped`), его offset коммитится, чтобы оно не блокировало партицию. Любая другая ошибка (например, недоступна БД) повторяется 5 раз с паузой, затем процесс завершается **без** коммита offset, и Kafka доставит сообщение снова после перезапуска.
- **Сборка профиля в Manage**: [apps/manage/src/merge.ts](apps/manage/src/merge.ts). Каждое событие меняет только свои колонки (`upsert` по `person_id`), поэтому порядок прихода событий не важен. Статус разделов (`done / pending / none / rejected`) вычисляется при чтении.

## Требования

- Docker с Compose v2 (проверено на Docker 29, Compose 5, macOS arm64).
- 4 ГБ свободной памяти для Docker (3 брокера по 512 МБ heap, PostgreSQL, 4 сервиса).
- Для разработки и запуска сервисов вне Docker (не обязательно): Node 24 или 26 и pnpm 12.

## Запуск с нуля

```bash
git clone <repo> mts && cd mts
docker compose up -d --build
```

Compose поднимает `kafka-1..3`, ждёт их healthcheck и запускает одноразовый контейнер `kafka-init` со скриптом `scripts/topics.sh` (он создаёт топики). Затем поднимаются PostgreSQL и сервисы; миграции БД каждый сервис применяет сам при старте.

- Регистрация: http://localhost:3000
- Поиск профиля: http://localhost:3001/manage

Порты на хост (`3000`, `3001`, `5432`, `29092`, `39092`, `49092`) открывает `compose.override.yml`, который `docker compose` подхватывает автоматически.

Создать 10 тестовых пользователей тем же запросом, что отправляет форма:

```bash
scripts/seed.sh 10
```

Остановить: `docker compose down` (данные сохраняются в volumes) или `docker compose down -v` (с удалением данных).

## Kafka: команды

```bash
# создание топиков (то же делает kafka-init при запуске)
docker compose run --rm kafka-init

# описание топиков: партиции, лидеры, реплики, ISR
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:19092,kafka-2:19092,kafka-3:19092 --describe --exclude-internal

# группы consumer-ов и LAG
docker compose exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:19092 --describe --group manage-group

# состояние кворума контроллеров KRaft
docker compose exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka-1:19092 describe --status
```

Listener-ы брокеров:

| Listener | Адрес | Для кого |
|---|---|---|
| `PLAINTEXT` | `kafka-N:19092` | контейнеры в сети compose (сервисы, утилиты) |
| `PLAINTEXT_HOST` | `localhost:29092`, `:39092`, `:49092` | процессы на хосте |
| `CONTROLLER` | `kafka-N:9093` | кворум KRaft |

Сервисы подключаются сразу к трём bootstrap-серверам: `KAFKA_BROKERS=kafka-1:19092,kafka-2:19092,kafka-3:19092`.
Для внутренних топиков (`__consumer_offsets`, `__transaction_state`) тоже задан RF=3, иначе отказ одного брокера мог бы остановить группы consumer-ов.

### Запуск сервиса вне Docker

На Node 24 `pnpm install` скачивает готовую сборку librdkafka (есть для macOS и Linux). Для Node 26 готовой сборки
нет, модуль собирается из исходников (нужны Xcode Command Line Tools); так проверено на macOS arm64 с Node 26.14:

```bash
pnpm install --ignore-scripts
# только для Node 26+: собрать нативный модуль (последовательно, параллельная сборка падает)
(cd node_modules/.pnpm/@confluentinc+kafka-javascript@*/node_modules/@confluentinc/kafka-javascript \
  && node "$(npm root -g)/npm/node_modules/node-gyp/bin/node-gyp.js" rebuild)

docker compose stop manage
cd apps/manage && pnpm start     # по умолчанию KAFKA_BROKERS=localhost:29092,localhost:39092,localhost:49092
```

Сервис подключается к брокерам через host-listener-ы и к PostgreSQL на `localhost:5432`.

## События

Конверт одинаковый во всех топиках; ключ сообщения — `personId`. Ниже реальные сообщения из системы.

| Топик | eventType | data |
|---|---|---|
| `person.events` | `PersonCreated` | `fullName, age, gender, hasJob` |
| `job.requests` | `JobAssignmentRequested` | `position, salary?` |
| `job.events` | `JobAssigned` | `position, salary?` |
| `card.requests` | `CardIssueRequested` | `number?` (нет номера — Cards генерирует) |
| `card.events` | `CardIssued` / `CardRejected` | `number` / `reason` |

```json
{"eventId":"01a23ba7-9180-758f-bceb-bf6e4b266107","eventType":"PersonCreated","personId":"01a23ba7-9180-758f-bceb-b9319a33b55a",
 "at":"2026-12-03T11:26:07.232Z","data":{"fullName":"Иванова Мария","age":62,"gender":"female","hasJob":true}}

{"eventId":"01a23ba7-9180-758f-bceb-c3cf17937a27","eventType":"JobAssignmentRequested","personId":"01a23ba7-9180-758f-bceb-b9319a33b55a",
 "at":"2026-12-03T11:26:07.232Z","data":{"position":"Менеджер","salary":117000}}

{"eventId":"01a23ba7-91eb-761d-8f3b-d40985ed95ec","eventType":"JobAssigned","personId":"01a23ba7-9180-758f-bceb-b9319a33b55a",
 "at":"2026-12-03T11:26:07.339Z","data":{"position":"Менеджер","salary":117000}}

{"eventId":"01a23ba7-9180-758f-bceb-c5553df4e544","eventType":"CardIssueRequested","personId":"01a23ba7-9180-758f-bceb-b9319a33b55a",
 "at":"2026-12-03T11:26:07.232Z","data":{}}

{"eventId":"01a23ba8-238e-76d9-b52e-f025e7849ab5","eventType":"CardIssueRequested","personId":"01a23ba8-238e-76d9-b52e-eb71327cb504",
 "at":"2026-12-03T11:26:44.622Z","data":{"number":"12345678"}}

{"eventId":"01a23ba7-91eb-70f5-96d3-d745fa272882","eventType":"CardIssued","personId":"01a23ba7-9119-70e2-bd63-aec1719dcc48",
 "at":"2026-12-03T11:26:07.339Z","data":{"number":"86477045"}}

{"eventId":"01a23ba8-2866-76d5-afca-05142b0e52ef","eventType":"CardRejected","personId":"01a23ba8-2795-72ff-a7b3-7b3745569b58",
 "at":"2026-12-03T11:26:45.862Z","data":{"reason":"Номер 12345678 уже выдан другому пользователю"}}
```

`personId` и `eventId` — UUIDv7. Номера карт — 8 случайных цифр, вымышленные. У человека не больше одной карты; ручной номер, уже выданный другому, даёт `CardRejected`.

## HTTP

| Сервис | Метод и путь | Что делает |
|---|---|---|
| Person | `GET /` | форма регистрации |
| Person | `POST /api/persons` | создать пользователя → `202 {"personId": "…"}`; ошибки валидации → `400` |
| Person | `GET /health` | проверка живости |
| Manage | `GET /manage` | поиск по ID или ФИО и просмотр профиля (`?id=…`, `?q=…`) |
| Manage | `GET /manage/api/profiles/:id` | профиль со статусами разделов; `404`, если события ещё не дошли |
| Manage | `GET /manage/api/profiles?name=…` | поиск по части ФИО (`ILIKE`, до 20 записей) |
| Manage | `POST /manage/debug/crash-next` | только при `DEBUG=1`, с заголовком `content-type: application/json` (защита от CSRF): следующая обработка завершит процесс после коммита БД, до коммита offset |

Страница профиля опрашивает API раз в секунду, пока какой-то раздел в статусе «обрабатывается».

## Развёртывание на VPS

На сервере (Ubuntu 24.04, Docker и Compose plugin) в firewall открыты только 22 и 80. Порты, которые публикует Docker, обходят ufw, поэтому `compose.override.yml` на VPS не должен подключаться. Это обеспечивает `COMPOSE_FILE` в `.env`.

```bash
git clone <repo> mts && cd mts
cp .env.example .env
docker run --rm caddy:2 caddy hash-password --plaintext 'пароль'   # хеш вставить в .env в одинарных кавычках
# в .env раскомментировать COMPOSE_FILE=compose.yml:compose.vps.yml и задать PG_PASSWORD, BASIC_AUTH_*
docker compose config | grep published    # должен быть только порт 80
docker compose up -d --build
```

Обновление: `git pull && docker compose up -d --build`. Caddy на `:80` с basic auth проксирует `/manage*` в Manage, остальное в Person.
Basic auth по HTTP без TLS передаёт пароль открытым текстом; это допустимо только для учебных вымышленных данных.

Скрипты экспериментов на VPS: `PERSON_URL=http://localhost MANAGE_URL=http://localhost AUTH=lab:пароль scripts/exp3.sh`.

## Разработка и тесты

```bash
pnpm install --ignore-scripts   # без сборки librdkafka: хватает для проверки типов и тестов
pnpm typecheck
pnpm test                        # vitest: сборка профиля Manage при любом порядке событий
cd apps/<сервис> && pnpm db:generate   # новая миграция после изменения src/schema.ts
```

## Что реализовано

- Kafka 4.4.0 (версия образа зафиксирована), 3 узла KRaft с совмещёнными ролями broker и controller, один кластер.
- 5 топиков: 3 партиции, RF=3, `min.insync.replicas=2`, хранение 7 дней; автосоздание топиков выключено.
- Producer-ы с `acks=all` и идемпотентностью, ключ `personId`, хеш murmur2 как в Java-клиенте.
- Transactional outbox в Person, Job и Cards: запись в БД и публикация события не расходятся.
- Consumer-ы с `enable.auto.commit=false` и ручным коммитом после сохранения в БД; inbox по `eventId` против дублей.
- Manage (`manage-group`) собирает профиль при любом порядке событий; статусы разделов «готово / обрабатывается / не указано / отклонено».
- Cards генерирует уникальный 8-значный номер или проверяет ручной номер на занятость.
- Веб-форма регистрации и страница поиска с опросом статуса.
- PostgreSQL: данные переживают перезапуск сервисов, повторная обработка не создаёт дублей.
- Скрипты пяти экспериментов и отчёт [EXPERIMENTS.md](EXPERIMENTS.md).
- Конфигурация для VPS: Caddy с basic auth, наружу открыт только порт 80.
