import { KafkaJS } from '@confluentinc/kafka-javascript'
import { z } from 'zod'
import { env } from './env.ts'
import { event, type Event } from './events.ts'
import { log, sleep } from './log.ts'

const kafkaLog = log.child({ lib: 'kafka' })
const fields = (extra?: { name?: string }) => ({ ...extra, name: undefined, client: extra?.name })
const logger: KafkaJS.Logger = {
  info: (msg, extra) => kafkaLog.info(fields(extra), msg),
  warn: (msg, extra) => kafkaLog.warn(fields(extra), msg),
  error: (msg, extra) => kafkaLog.error(fields(extra), msg),
  debug: (msg, extra) => kafkaLog.debug(fields(extra), msg),
  namespace: () => logger,
  setLogLevel: () => {},
}

const kafka = new KafkaJS.Kafka({ kafkaJS: { brokers: env.KAFKA_BROKERS.split(','), clientId: env.APP, logger } })

export async function makeProducer() {
  const producer = kafka.producer({ partitioner: 'murmur2_random', kafkaJS: { acks: -1, idempotent: true } })
  await producer.connect()
  log.info('producer connected')
  return producer
}

export type Meta = { topic: string; partition: number; offset: string }

const retries = 5

// Повторяет обработку с экспоненциальной паузой; если не вышло — завершает процесс без коммита offset
async function withRetry(meta: Meta, work: () => Promise<unknown>) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await work()
    } catch (err) {
      if (attempt >= retries) {
        log.fatal({ err, ...meta }, 'handler failed, exiting without commit')
        process.exit(1)
      }
      log.error({ err, ...meta, attempt }, 'handler failed, retrying')
      await sleep(250 * 2 ** attempt)
    }
  }
}

// Читает топики группой с ручным коммитом: offset+1 фиксируется только после успешной обработки
export async function consume(groupId: string, topics: string[], handle: (e: Event, meta: Meta) => Promise<unknown>) {
  const consumer = kafka.consumer({
    kafkaJS: { groupId, fromBeginning: true, autoCommit: false, sessionTimeout: 10000 },
  })
  await consumer.connect()
  await consumer.subscribe({ topics })
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const meta = { topic, partition, offset: message.offset }
      let parsed
      try {
        parsed = event.safeParse(JSON.parse(message.value?.toString() ?? ''))
      } catch (err) {
        parsed = { success: false as const, error: err as Error }
      }
      if (parsed.success) {
        log.info({ ...meta, eventId: parsed.data.eventId, eventType: parsed.data.eventType }, 'received')
        await withRetry(meta, () => handle(parsed.data, meta))
      } else {
        const reason = parsed.error instanceof z.ZodError ? z.prettifyError(parsed.error) : parsed.error.message
        log.warn({ ...meta, key: message.key?.toString(), reason }, 'invalid message, skipped')
      }
      await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }])
      log.debug({ ...meta }, 'offset committed')
    },
  })
  log.info({ groupId, topics }, 'consumer started')
  return consumer
}
