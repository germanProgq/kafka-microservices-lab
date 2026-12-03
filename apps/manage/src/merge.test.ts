import { describe, expect, it } from 'vitest'
import { makeEvent, type Event } from '@mts/kit/events'
import { patchOf, statusOf } from './merge.ts'

const id = '0193a5b0-0000-7000-8000-000000000001'

const fold = (events: Event[]) => events.reduce((row, e) => ({ ...row, ...patchOf(e) }), {})

function permutations<T>(xs: T[]): T[][] {
  if (xs.length <= 1) return [xs]
  return xs.flatMap((x, i) => permutations([...xs.slice(0, i), ...xs.slice(i + 1)]).map((rest) => [x, ...rest]))
}

describe('merge', () => {
  const person = makeEvent('PersonCreated', id, { fullName: 'Иванов Иван', age: 27, gender: 'male', hasJob: true })
  const job = makeEvent('JobAssigned', id, { position: 'Инженер', salary: 100000 })
  const card = makeEvent('CardIssued', id, { number: '12345678' })

  it('builds the same profile for any event order', () => {
    const results = permutations([person, job, card]).map(fold)
    for (const r of results) expect(r).toEqual(results[0])
    expect(statusOf(results[0])).toEqual({ person: 'done', job: 'done', card: 'done' })
    expect(results[0]).toMatchObject({ fullName: 'Иванов Иван', position: 'Инженер', salary: 100000, cardNumber: '12345678' })
  })

  it('reports pending sections before their events arrive', () => {
    expect(statusOf(undefined)).toEqual({ person: 'pending', job: 'pending', card: 'pending' })
    expect(statusOf(fold([job]))).toEqual({ person: 'pending', job: 'done', card: 'pending' })
  })

  it('marks job as none when the person has no job', () => {
    const noJob = makeEvent('PersonCreated', id, { fullName: 'Петрова Анна', age: 30, gender: 'female', hasJob: false })
    expect(statusOf(fold([noJob])).job).toBe('none')
  })

  it('keeps an issued card over a rejection in any order', () => {
    const rejected = makeEvent('CardRejected', id, { reason: 'busy' })
    expect(statusOf(fold([rejected])).card).toBe('rejected')
    expect(statusOf(fold([card, rejected])).card).toBe('done')
    expect(statusOf(fold([rejected, card])).card).toBe('done')
  })

  it('ignores request events', () => {
    expect(patchOf(makeEvent('CardIssueRequested', id, {}))).toBeNull()
  })
})
