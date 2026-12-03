import pg from 'pg'
import { drizzle, type NodePgDatabase, type NodePgQueryResultHKT } from 'drizzle-orm/node-postgres'
import { migrate } from 'drizzle-orm/node-postgres/migrator'
import type { PgDatabase } from 'drizzle-orm/pg-core'
import { env } from './env.ts'
import { log } from './log.ts'

export type Db = NodePgDatabase<Record<string, never>>
export type Tx = PgDatabase<NodePgQueryResultHKT, Record<string, never>>

export async function connect(database: string) {
  const pool = new pg.Pool({
    host: env.PG_HOST,
    port: env.PG_PORT,
    user: env.PG_USER,
    password: env.PG_PASSWORD,
    database,
    max: 10,
    connectionTimeoutMillis: 5000,
    statement_timeout: 10000,
  })
  pool.on('error', (err) => log.error({ err }, 'pg pool error'))
  const db: Db = drizzle(pool)
  await migrate(db, { migrationsFolder: './drizzle' })
  log.info({ database }, 'db ready')
  return { db, pool }
}
