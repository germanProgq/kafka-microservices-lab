import { pgTable, uuid, text, integer, timestamp } from 'drizzle-orm/pg-core'
export { outbox } from '@mts/kit/outbox'
export { inbox } from '@mts/kit/inbox'

export const jobs = pgTable('jobs', {
  personId: uuid('person_id').primaryKey(),
  position: text('position').notNull(),
  salary: integer('salary'),
  updatedAt: timestamp('updated_at', { withTimezone: true }).notNull().defaultNow(),
})
