import { pgTable, uuid, text, timestamp } from 'drizzle-orm/pg-core'
import type { Event } from './events.ts'
import type { Db, Tx } from './db.ts'
import { log } from './log.ts'

export const inbox = pgTable('inbox', {
  eventId: uuid('event_id').primaryKey(),
  eventType: text('event_type').notNull(),
  at: timestamp('at', { withTimezone: true }).notNull().defaultNow(),
})

// Выполняет обработку события ровно один раз: запись в inbox и изменение состояния в одной транзакции
export function handleOnce(db: Db, e: Event, work: (tx: Tx) => Promise<unknown>) {
  return db.transaction(async (tx) => {
    const fresh = await tx
      .insert(inbox)
      .values({ eventId: e.eventId, eventType: e.eventType })
      .onConflictDoNothing()
      .returning({ id: inbox.eventId })
    if (fresh.length === 0) {
      log.warn({ eventId: e.eventId, eventType: e.eventType, personId: e.personId }, 'dup eventId, skipped')
      return false
    }
    await work(tx)
    return true
  })
}
