import { pgTable, uuid, text, integer, timestamp } from 'drizzle-orm/pg-core'
export { outbox } from '@mts/kit/outbox'

export const persons = pgTable('persons', {
  id: uuid('id').primaryKey(),
  fullName: text('full_name').notNull(),
  age: integer('age').notNull(),
  gender: text('gender').notNull(),
  createdAt: timestamp('created_at', { withTimezone: true }).notNull().defaultNow(),
})
