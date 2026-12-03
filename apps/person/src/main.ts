import { Hono } from 'hono'
import { html } from 'hono/html'
import { csrf } from 'hono/csrf'
import { HTTPException } from 'hono/http-exception'
import { bodyLimit } from 'hono/body-limit'
import { serve } from '@hono/node-server'
import { z } from 'zod'
import { env } from '@mts/kit/env'
import { log, onStop } from '@mts/kit/log'
import { connect } from '@mts/kit/db'
import { makeProducer } from '@mts/kit/kafka'
import { cardNumber, gender, makeEvent, newId } from '@mts/kit/events'
import { startRelay, toOutbox } from '@mts/kit/outbox'
import { persons } from './schema.ts'
import { Page } from './page.tsx'

const blank = (v: unknown) => (v === null || (typeof v === 'string' && v.trim() === '') ? undefined : v)
const opt = <T extends z.ZodType>(s: T) => z.preprocess(blank, s.optional())

const input = z
  .object({
    fullName: z.string().trim().min(3).max(200),
    age: z.number().int().min(0).max(150),
    gender,
    position: opt(z.string().trim().min(1).max(100)),
    salary: opt(z.number().int().positive().max(1_000_000_000)),
    cardNumber: opt(cardNumber),
  })
  .refine((d) => d.salary === undefined || d.position !== undefined, {
    message: 'Зарплата указывается только вместе с должностью',
    path: ['salary'],
  })

const manageUrl = process.env.MANAGE_URL ?? '/manage'
const { db, pool } = await connect('person')
const producer = await makeProducer()
const stopRelay = startRelay(db, producer)

const app = new Hono()
app.use(csrf())
app.use('/api/*', bodyLimit({ maxSize: 16 * 1024 }))
app.onError((err, c) => {
  if (err instanceof HTTPException) return err.getResponse()
  log.error({ err, path: c.req.path }, 'request failed')
  return c.json({ error: 'Внутренняя ошибка' }, 500)
})
app.get('/', (c) => c.html(html`<!doctype html>${Page({ manageUrl })}`))
app.get('/health', (c) => c.json({ ok: true }))
app.post('/api/persons', async (c) => {
  const parsed = input.safeParse(await c.req.json().catch(() => null))
  if (!parsed.success) return c.json({ error: z.prettifyError(parsed.error) }, 400)
  const { fullName, age, gender, position, salary, cardNumber } = parsed.data
  const personId = newId()
  const hasJob = position !== undefined
  await db.transaction(async (tx) => {
    await tx.insert(persons).values({ id: personId, fullName, age, gender })
    await toOutbox(tx, [
      makeEvent('PersonCreated', personId, { fullName, age, gender, hasJob }),
      ...(hasJob ? [makeEvent('JobAssignmentRequested', personId, { position, salary })] : []),
      makeEvent('CardIssueRequested', personId, { number: cardNumber }),
    ])
  })
  log.info({ personId, hasJob, manualCard: cardNumber !== undefined }, 'person created')
  return c.json({ personId }, 202)
})

const server = serve({ fetch: app.fetch, port: env.PORT ?? 3000 }, (i) => log.info({ port: i.port }, 'listening'))
onStop(
  () => new Promise((r) => server.close(r)),
  stopRelay,
  () => producer.flush({ timeout: 5000 }),
  () => producer.disconnect(),
  () => pool.end(),
)
