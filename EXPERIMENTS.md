# Эксперименты с Kafka

Все эксперименты запускаются скриптами из `scripts/` на работающем стенде (`docker compose up -d --build`).
Полный вывод каждого прогона лежит в `results/expN.txt`. Ниже ключевые фрагменты из него: значения не менялись,
но длинные строки и идентификаторы сокращены (`…`), часть колонок и полей логов (время, hostname, пустые колонки) убрана.
Прогон: локальный Docker на macOS arm64, Kafka `apache/kafka:4.4.0`.

```bash
scripts/exp1.sh 2>&1 | tee results/exp1.txt    # и так далее для exp2 … exp5; команды скрипт печатает в stderr
```

---

## Эксперимент 1. Партиции и распределение записей

Скрипт сначала возвращает лидерство preferred-репликам (`kafka-leader-election --election-type preferred`), чтобы
убрать след прошлых экспериментов с отказом брокера. Затем показывает `kafka-topics --describe`, создаёт 10 пользователей через `POST /api/persons` (тот же запрос, что отправляет форма),
затем консольным producer-ом (`parse.key=true`, `acks=all`) отправляет 5 сообщений с ключом последнего созданного `personId`.

**Топик, лидеры и реплики** (лидеры и реплики разнесены по трём брокерам):

```
Topic: person.events  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2,retention.ms=604800000
  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 1,2,3
  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 1,2,3
```

Каждый брокер — лидер одной партиции и follower двух других. Остальные четыре топика описаны так же: 3 партиции, RF=3, ISR из трёх брокеров.

**Сообщения с одним ключом** (`print.partition`, `print.offset`, `print.key`):

```
Partition:0 | Offset:54 | 01a23bd3-f380-708c-98bd-942d1cd2d110 | {"at":"…","data":{"age":53,"gender":"female","hasJob":true,"fullName":"Петрова Анна"},…,"eventType":"PersonCreated"}
Partition:0 | Offset:55 | 01a23bd3-f380-708c-98bd-942d1cd2d110 | {"test":"same key #1"}
Partition:0 | Offset:56 | 01a23bd3-f380-708c-98bd-942d1cd2d110 | {"test":"same key #2"}
Partition:0 | Offset:57 | 01a23bd3-f380-708c-98bd-942d1cd2d110 | {"test":"same key #3"}
Partition:0 | Offset:58 | 01a23bd3-f380-708c-98bd-942d1cd2d110 | {"test":"same key #4"}
Partition:0 | Offset:59 | 01a23bd3-f380-708c-98bd-942d1cd2d110 | {"test":"same key #5"}
```

Событие `PersonCreated` (его отправило приложение через librdkafka) и пять сообщений консольного Java-producer-а
попали в одну партицию 0 и идут подряд по offset. Два разных клиента дают одну партицию, потому что приложение явно
использует `murmur2_random`, тот же хеш ключа, что у Java-клиента.

**Распределение всех сообщений и конечные offsets:**

```
  60 Partition:0
  53 Partition:1
  37 Partition:2

person.events:0:60   person.events:1:53   person.events:2:37
job.requests:0:35    job.requests:1:36    job.requests:2:24
card.requests:0:48   card.requests:1:48   card.requests:2:37
```

Разные `personId` распределяются по всем трём партициям (в `person.events` есть и тестовые сообщения из прошлых
прогонов, поэтому счётчики больше 10). Тестовые сообщения не по схеме Manage прочитал, отметил в логе
и закоммитил, не блокируя партицию:

```
{"level":40,"name":"manage","topic":"person.events","partition":0,"offset":"55","key":"01a23bd3-…","reason":"✖ Invalid discriminator value. …","msg":"invalid message, skipped"}
```

**Вопрос: зачем нужны партиции и почему порядок гарантирован только внутри партиции?**

Партиция — единица масштабирования и параллелизма. Топик делится на партиции, они лежат на разных брокерах
(у каждой свой лидер), поэтому запись и хранение распределяются по кластеру. Внутри группы каждую партицию читает
ровно один consumer, значит партиций должно быть не меньше, чем consumer-ов, которые нужно загрузить работой.
Партиция также служит единицей репликации.

Каждая партиция — отдельный упорядоченный журнал (append-only log) с собственными offset-ами. Между партициями общего
порядка нет: их пишут разные лидеры и читают разные consumer-ы с разной скоростью, а глобальная очередь сделала бы
параллелизм невозможным. Поэтому порядок нужен только там, где он важен, и задаётся ключом: одинаковый ключ
(`hash(key) % partitions`) всегда даёт одну партицию, пока не меняется число партиций или partitioner.
В этой системе ключ `personId`, поэтому события одного человека в каждом топике упорядочены.

---

## Эксперимент 2. Consumer groups

Консольные consumer-ы запускаются отдельными контейнерами `apache/kafka:4.4.0` (`tc-1`…`tc-6` в группе `test-consumers`,
`other-1` в `other-group`). Перед запуском скрипт ждёт, пока в группе не останется участников прошлых прогонов,
и сдвигает offsets групп на конец топика.

**Два consumer-а в `test-consumers`:** range-assignor отдал одному две партиции, другому одну.

```
GROUP           CONSUMER-ID             HOST          #PARTITIONS  CURRENT-ASSIGNMENT
test-consumers  console-consumer-4816…  /172.18.0.10  2            person.events:0,1
test-consumers  console-consumer-7144…  /172.18.0.11  1            person.events:2
```

После создания 9 пользователей (плюс 6 позже, итого 15 событий `PersonCreated`) каждый получил сообщения только из своих партиций:

```
-- tc-1 получил:   5 Partition:0   2 Partition:1
-- tc-2 получил:   2 Partition:2
```

**Шесть consumer-ов:** партиций 3, поэтому трое участников без партиций (`#PARTITIONS 0`) и ничего не читают.

```
test-consumers  console-consumer-6aab…  /172.18.0.12  0
test-consumers  console-consumer-d1d2…  /172.18.0.13  0
test-consumers  console-consumer-0b7b…  /172.18.0.15  1  person.events:0
test-consumers  console-consumer-4816…  /172.18.0.10  1  person.events:1
test-consumers  console-consumer-7144…  /172.18.0.11  0
test-consumers  console-consumer-547d…  /172.18.0.14  1  person.events:2
```

**Consumer в другой группе `other-group`** получил все 15 сообщений из всех трёх партиций. Группа `test-consumers`
поделила те же 15 сообщений между участниками (7 + 2 + 1 + 5):

```
-- tc-5 получил:     1 Partition:2
-- tc-6 получил:     5 Partition:0
-- other-1 получил: 10 Partition:0   2 Partition:1   3 Partition:2
```

У `other-group` свои закоммиченные offsets (сдвинутые в начале скрипта), поэтому она прочитала и сообщения,
записанные до её подключения. Это видно по `LAG 0` во всех трёх партициях в конце прогона.

**Остановка consumer-а с партицией** (`docker stop tc-6`, у него была `person.events:0`): группа прошла rebalance,
партиции перераспределились между пятью оставшимися, бывший простаивающий участник `6aab…` получил партицию.

```
test-consumers  console-consumer-6aab…  /172.18.0.12  1  person.events:2
test-consumers  console-consumer-d1d2…  /172.18.0.13  0
test-consumers  console-consumer-4816…  /172.18.0.10  1  person.events:0
test-consumers  console-consumer-7144…  /172.18.0.11  0
test-consumers  console-consumer-547d…  /172.18.0.14  1  person.events:1
```

**Вопросы.**

- *Все ли consumer-ы получают партиции?* Нет. Внутри группы партиция назначается ровно одному участнику, поэтому
  активных consumer-ов не больше числа партиций (3). Остальные трое стоят в резерве и забирают партиции при отказе
  или уходе кого-то из активных.
- *Два consumer-а в одной группе и consumer-ы в разных группах.* В одной группе они делят партиции и вместе
  обрабатывают поток: каждое сообщение получает один участник (масштабирование обработки). Разные группы независимы:
  у каждой свои offsets, и каждая получает все сообщения топика (рассылка разным приложениям; так Manage и
  `other-group` читают один `person.events`, не мешая друг другу).
- *Что происходит при остановке consumer-а?* Он покидает группу (при штатной остановке сразу, при падении по истечении
  `session.timeout.ms`), координатор запускает rebalance, и его партиции передаются оставшимся участникам. Новый
  владелец продолжает с последнего закоммиченного offset, поэтому незакоммиченные сообщения будут прочитаны повторно
  (at-least-once).

---

## Эксперимент 3. Остановка микросервиса

`docker compose stop manage` → `scripts/seed.sh 8` → LAG → `docker compose start manage` → LAG до нуля → проверка профилей в БД.

**Пока Manage остановлен:** события записаны в Kafka (растёт `LOG-END-OFFSET`), а закоммиченный offset группы стоит на месте.

```
Consumer group 'manage-group' has no active members.

GROUP         TOPIC          PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
manage-group  card.events    0          18              22              4
manage-group  card.events    1          26              28              2
manage-group  card.events    2          19              21              2
manage-group  job.events     0          11              15              4
manage-group  job.events     1          23              25              2
manage-group  job.events     2          15              16              1
manage-group  person.events  0          18              22              4
manage-group  person.events  1          31              33              2
manage-group  person.events  2          19              21              2
суммарный LAG: 23
```

8 событий `PersonCreated`, 7 `JobAssigned` (у одного пользователя нет должности) и 8 `CardIssued`: Job и Cards
продолжали работать, им Manage не нужен.

**После запуска:**

```
14:22:27 LAG=0
Manage после старта обработал накопленных событий: 23
```

Все 23 события обработаны в течение пары секунд после старта; в `describe` у каждой партиции `LAG 0` и есть consumer `manage-…`.

**Профили в БД Manage:**

```
 profiles | with_card
----------+-----------
        8 |         8
```

Полный список (ФИО, должность, зарплата, номер карты) есть в `results/exp3.txt`.

**Вопрос: что происходило с сообщениями и LAG?**

Kafka хранит сообщения независимо от того, прочитаны они или нет (`retention.ms` — 7 дней), поэтому остановка
consumer-а ничего не удаляет. Producer-ы (Person, Job, Cards) продолжали писать, конец журнала (`LOG-END-OFFSET`) рос,
а закоммиченный offset `manage-group` остался там, где Manage остановился. LAG — разница между ними, то есть число
непрочитанных группой сообщений; он вырос до 23. После запуска Manage присоединился к группе, получил партиции,
продолжил с закоммиченных offset-ов, обработал накопившиеся события и после каждого закоммитил offset. LAG упал до 0,
профили собраны полностью, без потерь.

---

## Эксперимент 4. Отказ одного брокера Kafka

Скрипт находит лидера партиции 0 топика `person.events`, останавливает этот брокер и выполняет все команды через другой узел.

**До отказа** лидер партиции 0 и активный контроллер KRaft — один узел, kafka-2:

```
Partition: 0  Leader: 2  Replicas: 1,2,3  Isr: 1,2,3
Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 1,2,3
Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 1,2,3
LeaderId: 2   LeaderEpoch: 2   (kafka-metadata-quorum describe --status)
сообщений в person.events: 80
```

**`docker compose stop kafka-2`, через 10 секунд** лидеры партиций 0 и 1 переехали на другие реплики из ISR,
ISR сократился до двух брокеров, кворум выбрал нового контроллера:

```
Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,3
Partition: 1  Leader: 3  Replicas: 2,3,1  Isr: 1,3
Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 1,3
LeaderId: 1   LeaderEpoch: 3
```

`--under-replicated-partitions` показывает все 15 партиций прикладных топиков (у каждой 2 из 3 реплик в ISR).

**Запись и чтение продолжаются.** Созданы 3 пользователя через приложение и записано одно сообщение консольным
producer-ом с `acks=all`; все три профиля собраны полностью:

```
сообщений в person.events: было 80, стало 84 (старые данные на месте)

 01a23ba5-f865-… | Козлов Пётр    |           | 85697971
 01a23ba5-f870-… | Иванова Ирина  | Бухгалтер | 55124828
 01a23ba5-f87a-… | Соколова Елена |           | 62054264
```

**Брокер возвращён:** через 4 секунды он догнал лидеров и вернулся в ISR.

```
14:24:38 under-replicated partitions: 15
14:24:42 under-replicated partitions: 0
Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
Partition: 1  Leader: 3  Replicas: 2,3,1  Isr: 1,2,3
Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 1,2,3

NodeId  LogEndOffset  Lag  Status
1       1411          0    Leader
2       1411          0    Follower
3       1411          0    Follower
```

Лидерство не вернулось на kafka-2 сразу: preferred-лидера (первая реплика в списке) Kafka восстанавливает фоновой
проверкой (`auto.leader.rebalance.enable`, по умолчанию раз в 5 минут) или командой `kafka-leader-election`.

**Вопрос: за счёт чего кластер продолжил работу?**

- **Репликация.** У каждой партиции три копии на разных брокерах. Записанное с `acks=all` подтверждено всеми репликами
  из ISR, поэтому после отказа одного брокера данные остались на двух других; 80 сообщений до отказа никуда не делись.
- **Выбор нового лидера партиции.** Контроллер заметил отказ и назначил лидером другую реплику из ISR (только они
  гарантированно содержат все подтверждённые сообщения). Клиенты обновили метаданные и переключились на нового лидера:
  сервисы подключены сразу к трём bootstrap-серверам, им не важно, какой брокер выпал.
- **`min.insync.replicas=2`.** При двух живых репликах ISR=2, условие выполняется, и запись с `acks=all` проходит.
  Если бы упал ещё один брокер, запись в эти партиции отклонялась бы (`NOT_ENOUGH_REPLICAS`), а не принималась
  с риском потери.
- **Кворум контроллеров KRaft.** Метаданные кластера хранит Raft-кворум из трёх контроллеров. Остановленный kafka-2
  был активным контроллером; оставшиеся двое составляют большинство (2 из 3), поэтому выбрали нового лидера кворума
  (kafka-1, эпоха 2 → 3), и кластер продолжил управлять лидерами партиций. Без большинства изменения метаданных были бы
  невозможны.
- Для `__consumer_offsets` тоже задан RF=3, поэтому группы consumer-ов не потеряли координатора и закоммиченные offsets.

---

## Эксперимент 5. Повторная обработка

Скрипт перезапускает Manage с `DEBUG=1`, вызывает `POST /manage/debug/crash-next` (с `content-type: application/json`, иначе сработает CSRF-защита) и создаёт пользователя. Manage обрабатывает
следующее новое событие: в одной транзакции записывает `eventId` в `inbox` и обновляет `profiles`, делает `COMMIT`,
а затем вызывает `process.exit(1)` **до** `commitOffsets`. Docker перезапускает контейнер (`restart: unless-stopped`).

```
personId: 01a23bd8-5eb5-74d8-aaa6-b89fe5da43df
RestartCount: 0 -> 1
```

**Логи Manage для этого `eventId`** (pino, JSON; время и hostname убраны):

```
{"level":30,"topic":"person.events","partition":1,"offset":"55","eventId":"01a23bd8-5eb6-7192-bd10-67eefe91ab5d","eventType":"PersonCreated","msg":"received"}
{"level":30,"eventId":"01a23bd8-5eb6-7192-bd10-67eefe91ab5d","eventType":"PersonCreated","personId":"01a23bd8-5eb5-74d8-aaa6-b89fe5da43df","msg":"profile updated"}
{"level":60,"topic":"person.events","partition":1,"offset":"55","eventId":"01a23bd8-5eb6-7192-bd10-67eefe91ab5d","msg":"crash-next: exiting after db commit, before offset commit"}
{"level":30,"topic":"person.events","partition":1,"offset":"55","eventId":"01a23bd8-5eb6-7192-bd10-67eefe91ab5d","eventType":"PersonCreated","msg":"received"}
{"level":40,"eventId":"01a23bd8-5eb6-7192-bd10-67eefe91ab5d","eventType":"PersonCreated","personId":"01a23bd8-5eb5-74d8-aaa6-b89fe5da43df","msg":"dup eventId, skipped"}
```

После перезапуска тот же offset 55 партиции 1 получен второй раз. Обработчик увидел `eventId` в `inbox`, пропустил
бизнес-операцию и закоммитил offset.

**Проверка БД:**

```
 inbox_rows | profile_rows
------------+--------------
          1 |            1
```

**Вопрос: почему Kafka может повторно передать событие и как защищаться?**

Kafka помнит только закоммиченный offset группы. Обработка и коммит offset — два разных действия, и между ними
процесс может упасть (как здесь), может пропасть сеть до координатора или может случиться rebalance. После перезапуска
consumer продолжит с последнего закоммиченного offset и получит сообщение снова. Повторы бывают и со стороны producer-а:
outbox relay мог отправить пачку, но упасть до пометки `sent_at`. Это семантика at-least-once: сообщение не теряется,
но может прийти больше одного раза.

Поэтому обработчик должен быть идемпотентным:

1. У каждого события уникальный `eventId`, назначенный один раз при создании (в outbox), так что повторная отправка
   несёт тот же id.
2. Consumer в **одной транзакции БД** записывает `eventId` в таблицу `inbox` (первичный ключ, `ON CONFLICT DO NOTHING`)
   и меняет бизнес-данные. Если вставка ничего не вставила, событие уже обработано: изменения не выполняются.
3. Offset коммитится только после `COMMIT` транзакции. Падение до коммита транзакции откатывает и `inbox`, и изменения
   (сообщение придёт снова и обработается); падение после — даёт повтор, который отсечёт `inbox`.

Дополнительно сами операции сделаны идемпотентными по смыслу: `upsert` по `person_id` в Manage и Job, проверка
«у человека уже есть карта» в Cards.

### Дополнительно: отказ БД во время обработки

Проверка вручную, без скрипта: остановлен PostgreSQL, консольным producer-ом в `person.events` записано валидное
событие `PersonCreated`. Manage 4 раза повторил обработку с паузой, затем завершился без коммита offset; Docker
перезапускал его, пока БД была недоступна. После запуска PostgreSQL тот же offset был получен снова и обработан один раз:

```
{"level":30,"topic":"person.events","partition":0,"offset":"60","eventId":"563a6d58-…","msg":"received"}
{"level":50,"topic":"person.events","partition":0,"offset":"60","attempt":1,"msg":"handler failed, retrying"}
…                                                                 attempt 2, 3, 4
{"level":60,"topic":"person.events","partition":0,"offset":"60","msg":"handler failed, exiting without commit"}
{"level":30,"topic":"person.events","partition":0,"offset":"60","eventId":"563a6d58-…","msg":"received"}
{"level":30,"eventId":"563a6d58-…","personId":"55ebc2ab-…","msg":"profile updated"}

inbox_rows | profile_rows  →  1 | 1
```
