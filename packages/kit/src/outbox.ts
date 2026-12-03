import { pgTable, uuid, text, jsonb, timestamp, index } from 'drizzle-orm/pg-core'
import { asc, inArray, isNull, sql } from 'drizzle-orm'
import type { KafkaJS } from '@confluentinc/kafka-javascript'
import { topicOf, type Event } from './events.ts'
import type { Db, Tx } from './db.ts'
import { log, sleep } from './log.ts'

export const outbox = pgTable(
  'outbox',
  {
    id: uuid('id').primaryKey(),
    topic: text('topic').notNull(),
    key: text('key').notNull(),
    payload: jsonb('payload').$type<Event>().notNull(),
    createdAt: timestamp('created_at', { withTimezone: true }).notNull().defaultNow(),
    sentAt: timestamp('sent_at', { withTimezone: true }),
  },
  (t) => [index('outbox_unsent').on(t.id).where(sql`sent_at is null`)],
)

export function toOutbox(tx: Tx, events: Event[]) {
  return tx
    .insert(outbox)
    .values(events.map((e) => ({ id: e.eventId, topic: topicOf[e.eventType], key: e.personId, payload: e })))
}

// Отправляет пачку неотправленных событий в Kafka и помечает их отправленными в той же транзакции
async function relayOnce(db: Db, producer: KafkaJS.Producer) {
  return db.transaction(async (tx) => {
    const rows = await tx
      .select()
      .from(outbox)
      .where(isNull(outbox.sentAt))
      .orderBy(asc(outbox.id))
      .limit(100)
      .for('update', { skipLocked: true })
    if (rows.length === 0) return 0
    const byTopic = Map.groupBy(rows, (r) => r.topic)
    await producer.sendBatch({
      topicMessages: [...byTopic].map(([topic, msgs]) => ({
        topic,
        messages: msgs.map((m) => ({ key: m.key, value: JSON.stringify(m.payload) })),
      })),
    })
    await tx.update(outbox).set({ sentAt: new Date() }).where(inArray(outbox.id, rows.map((r) => r.id)))
    log.info({ count: rows.length, ids: rows.map((r) => r.id) }, 'outbox relayed')
    return rows.length
  })
}

export function startRelay(db: Db, producer: KafkaJS.Producer) {
  let running = true
  const loop = (async () => {
    while (running) {
      const sent = await relayOnce(db, producer).catch((err) => {
        log.error({ err }, 'outbox relay failed, will retry')
        return -1
      })
      if (sent <= 0) await sleep(sent < 0 ? 1000 : 200)
    }
  })()
  return async () => {
    running = false
    await loop
  }
}
