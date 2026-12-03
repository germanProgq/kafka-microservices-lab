import { Hono } from 'hono'
import { html } from 'hono/html'
import { csrf } from 'hono/csrf'
import { HTTPException } from 'hono/http-exception'
import { serve } from '@hono/node-server'
import { eq, ilike } from 'drizzle-orm'
import { z } from 'zod'
import { env } from '@mts/kit/env'
import { log, onStop } from '@mts/kit/log'
import { connect } from '@mts/kit/db'
import { consume } from '@mts/kit/kafka'
import { handleOnce } from '@mts/kit/inbox'
import { profiles } from './schema.ts'
import { patchOf, statusOf } from './merge.ts'
import { Page } from './page.tsx'

const { db, pool } = await connect('manage')
let crashNext = false

const consumer = await consume('manage-group', ['person.events', 'job.events', 'card.events'], async (e, meta) => {
  const patch = patchOf(e)
  if (!patch) return log.warn({ eventType: e.eventType }, 'unexpected event, ignored')
  const fresh = await handleOnce(db, e, (tx) =>
    tx
      .insert(profiles)
      .values({ personId: e.personId, ...patch })
      .onConflictDoUpdate({ target: profiles.personId, set: { ...patch, updatedAt: new Date() } }),
  )
  if (fresh) log.info({ eventId: e.eventId, eventType: e.eventType, personId: e.personId }, 'profile updated')
  if (fresh && crashNext) {
    log.fatal({ ...meta, eventId: e.eventId }, 'crash-next: exiting after db commit, before offset commit')
    process.exit(1)
  }
})

const app = new Hono().basePath('/manage')
app.use(csrf())
app.onError((err, c) => {
  if (err instanceof HTTPException) return err.getResponse()
  log.error({ err, path: c.req.path }, 'request failed')
  return c.json({ error: 'Внутренняя ошибка' }, 500)
})
app.get('/', (c) => c.html(html`<!doctype html>${Page({ personUrl: process.env.PERSON_URL ?? '/' })}`))
app.get('/api/profiles/:id', async (c) => {
  const id = z.uuid().safeParse(c.req.param('id'))
  if (!id.success) return c.json({ error: 'Некорректный personId' }, 400)
  const [row] = await db.select().from(profiles).where(eq(profiles.personId, id.data))
  if (!row) return c.json({ error: 'Профиль не найден' }, 404)
  return c.json({ ...row, status: statusOf(row) })
})
app.get('/api/profiles', async (c) => {
  const name = z.string().trim().min(1).max(200).safeParse(c.req.query('name'))
  if (!name.success) return c.json({ error: 'Укажите ФИО для поиска' }, 400)
  const pattern = `%${name.data.replace(/[\\%_]/g, '\\$&')}%`
  const rows = await db
    .select({ personId: profiles.personId, fullName: profiles.fullName, age: profiles.age })
    .from(profiles)
    .where(ilike(profiles.fullName, pattern))
    .orderBy(profiles.fullName)
    .limit(20)
  return c.json(rows)
})
if (env.DEBUG) {
  app.post('/debug/crash-next', (c) => {
    crashNext = true
    log.warn('crash-next armed')
    return c.json({ armed: true })
  })
}

const server = serve({ fetch: app.fetch, port: env.PORT ?? 3001 }, (i) => log.info({ port: i.port }, 'listening'))
onStop(
  () => new Promise((r) => server.close(r)),
  () => consumer.disconnect(),
  () => pool.end(),
)
