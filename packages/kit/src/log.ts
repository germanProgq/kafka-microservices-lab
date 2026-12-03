import pino from 'pino'
import { env } from './env.ts'

export const log = pino({ name: env.APP, level: env.LOG_LEVEL })

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

export function onStop(...steps: Array<() => Promise<unknown>>) {
  const stop = async () => {
    log.info('shutting down')
    for (const step of steps) await step().catch((err) => log.error({ err }, 'shutdown step failed'))
    process.exit(0)
  }
  process.once('SIGTERM', stop)
  process.once('SIGINT', stop)
}
