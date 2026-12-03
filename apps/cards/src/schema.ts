import { pgTable, uuid, text, timestamp } from 'drizzle-orm/pg-core'
export { outbox } from '@mts/kit/outbox'
export { inbox } from '@mts/kit/inbox'

export const cards = pgTable('cards', {
  personId: uuid('person_id').primaryKey(),
  number: text('number').notNull().unique(),
  createdAt: timestamp('created_at', { withTimezone: true }).notNull().defaultNow(),
})
