import { log, onStop } from '@mts/kit/log'
import { connect } from '@mts/kit/db'
import { consume, makeProducer } from '@mts/kit/kafka'
import { makeEvent } from '@mts/kit/events'
import { handleOnce } from '@mts/kit/inbox'
import { startRelay, toOutbox } from '@mts/kit/outbox'
import { jobs } from './schema.ts'

const { db, pool } = await connect('job')
const producer = await makeProducer()
const stopRelay = startRelay(db, producer)

const consumer = await consume('job-group', ['job.requests'], async (e) => {
  if (e.eventType !== 'JobAssignmentRequested') return log.warn({ eventType: e.eventType }, 'unexpected event, ignored')
  const { position, salary } = e.data
  await handleOnce(db, e, async (tx) => {
    await tx
      .insert(jobs)
      .values({ personId: e.personId, position, salary })
      .onConflictDoUpdate({ target: jobs.personId, set: { position, salary: salary ?? null, updatedAt: new Date() } })
    await toOutbox(tx, [makeEvent('JobAssigned', e.personId, { position, salary })])
    log.info({ personId: e.personId, position }, 'job assigned')
  })
})

onStop(
  () => consumer.disconnect(),
  stopRelay,
  () => producer.flush({ timeout: 5000 }),
  () => producer.disconnect(),
  () => pool.end(),
)
