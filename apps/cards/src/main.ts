import { randomInt } from 'node:crypto'
import { eq } from 'drizzle-orm'
import { log, onStop } from '@mts/kit/log'
import { connect, type Tx } from '@mts/kit/db'
import { consume, makeProducer } from '@mts/kit/kafka'
import { makeEvent } from '@mts/kit/events'
import { handleOnce } from '@mts/kit/inbox'
import { startRelay, toOutbox } from '@mts/kit/outbox'
import { cards } from './schema.ts'

const { db, pool } = await connect('cards')
const producer = await makeProducer()
const stopRelay = startRelay(db, producer)

async function claim(tx: Tx, personId: string, number: string) {
  const rows = await tx.insert(cards).values({ personId, number }).onConflictDoNothing({ target: cards.number }).returning()
  return rows.length > 0
}

// Генерирует случайный 8-значный номер, повторяя попытку при совпадении с уже выданным
async function generate(tx: Tx, personId: string) {
  for (let attempt = 0; attempt < 20; attempt++) {
    const number = String(randomInt(10_000_000, 100_000_000))
    if (await claim(tx, personId, number)) return number
  }
  throw new Error('no free card number after 20 attempts')
}

const consumer = await consume('cards-group', ['card.requests'], async (e) => {
  if (e.eventType !== 'CardIssueRequested') return log.warn({ eventType: e.eventType }, 'unexpected event, ignored')
  const personId = e.personId
  await handleOnce(db, e, async (tx) => {
    const [mine] = await tx.select().from(cards).where(eq(cards.personId, personId))
    if (mine) {
      log.info({ personId, number: mine.number }, 'card exists, re-emitted')
      return toOutbox(tx, [makeEvent('CardIssued', personId, { number: mine.number })])
    }
    const wanted = e.data.number
    if (wanted && !(await claim(tx, personId, wanted))) {
      log.info({ personId, number: wanted }, 'card number taken, rejected')
      return toOutbox(tx, [makeEvent('CardRejected', personId, { reason: `Номер ${wanted} уже выдан другому пользователю` })])
    }
    const number = wanted ?? (await generate(tx, personId))
    log.info({ personId, number, manual: Boolean(wanted) }, 'card issued')
    return toOutbox(tx, [makeEvent('CardIssued', personId, { number })])
  })
})

onStop(
  () => consumer.disconnect(),
  stopRelay,
  () => producer.flush({ timeout: 5000 }),
  () => producer.disconnect(),
  () => pool.end(),
)
