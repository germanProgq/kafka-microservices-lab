import { pgTable, uuid, text, integer, boolean, timestamp } from 'drizzle-orm/pg-core'
export { inbox } from '@mts/kit/inbox'

export const profiles = pgTable('profiles', {
  personId: uuid('person_id').primaryKey(),
  fullName: text('full_name'),
  age: integer('age'),
  gender: text('gender'),
  hasJob: boolean('has_job'),
  position: text('position'),
  salary: integer('salary'),
  cardNumber: text('card_number'),
  cardRejectReason: text('card_reject_reason'),
  updatedAt: timestamp('updated_at', { withTimezone: true }).notNull().defaultNow(),
})

export type Profile = typeof profiles.$inferSelect
