import { z } from 'zod'

export const env = z
  .object({
    APP: z.string().default('app'),
    KAFKA_BROKERS: z.string().default('localhost:29092,localhost:39092,localhost:49092'),
    PG_HOST: z.string().default('localhost'),
    PG_PORT: z.coerce.number().int().default(5432),
    PG_USER: z.string().default('postgres'),
    PG_PASSWORD: z.string().default('postgres'),
    PORT: z.coerce.number().int().optional(),
    DEBUG: z.string().optional().transform((v) => v === '1'),
    LOG_LEVEL: z.string().default('info'),
  })
  .parse(process.env)
