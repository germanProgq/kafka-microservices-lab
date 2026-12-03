import { z } from 'zod'
import { v7 } from 'uuid'

export const cardNumber = z.string().regex(/^\d{8}$/, 'Номер карты: 8 цифр')
export const gender = z.enum(['male', 'female'])
const job = z.object({ position: z.string().min(1).max(100), salary: z.number().int().positive().max(2_147_483_647).optional() })

const base = { eventId: z.uuid(), personId: z.uuid(), at: z.iso.datetime() }
const ev = <T extends string, D extends z.ZodType>(type: T, data: D) =>
  z.object({ ...base, eventType: z.literal(type), data })

export const event = z.discriminatedUnion('eventType', [
  ev(
    'PersonCreated',
    z.object({ fullName: z.string().min(1).max(200), age: z.number().int().min(0).max(150), gender, hasJob: z.boolean() }),
  ),
  ev('JobAssignmentRequested', job),
  ev('JobAssigned', job),
  ev('CardIssueRequested', z.object({ number: cardNumber.optional() })),
  ev('CardIssued', z.object({ number: cardNumber })),
  ev('CardRejected', z.object({ reason: z.string() })),
])

export type Event = z.infer<typeof event>
export type EventType = Event['eventType']
export type EventOf<T extends EventType> = Extract<Event, { eventType: T }>

export const topicOf = {
  PersonCreated: 'person.events',
  JobAssignmentRequested: 'job.requests',
  JobAssigned: 'job.events',
  CardIssueRequested: 'card.requests',
  CardIssued: 'card.events',
  CardRejected: 'card.events',
} as const satisfies Record<EventType, string>

export const newId = v7

export function makeEvent<T extends EventType>(eventType: T, personId: string, data: EventOf<T>['data']) {
  return { eventId: newId(), eventType, personId, at: new Date().toISOString(), data } as EventOf<T>
}
