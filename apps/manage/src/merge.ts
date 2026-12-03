import type { Event } from '@mts/kit/events'
import type { Profile } from './schema.ts'

export type Patch = Partial<Omit<Profile, 'personId' | 'updatedAt'>>
export type Status = 'done' | 'pending' | 'none' | 'rejected'

export function patchOf(e: Event): Patch | null {
  switch (e.eventType) {
    case 'PersonCreated':
      return { fullName: e.data.fullName, age: e.data.age, gender: e.data.gender, hasJob: e.data.hasJob }
    case 'JobAssigned':
      return { position: e.data.position, salary: e.data.salary ?? null }
    case 'CardIssued':
      return { cardNumber: e.data.number }
    case 'CardRejected':
      return { cardRejectReason: e.data.reason }
    default:
      return null
  }
}

export function statusOf(p: Patch | undefined): Record<'person' | 'job' | 'card', Status> {
  return {
    person: p?.fullName ? 'done' : 'pending',
    job: p?.position ? 'done' : p?.hasJob === false ? 'none' : 'pending',
    card: p?.cardNumber ? 'done' : p?.cardRejectReason ? 'rejected' : 'pending',
  }
}
