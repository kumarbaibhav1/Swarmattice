import { Pool } from "pg";

const globalForDatabase = globalThis as unknown as { swarmatticePgPool?: Pool };

/** Shared PostgreSQL adapter for identity and billing repositories. */
export const database =
  globalForDatabase.swarmatticePgPool ??
  new Pool({
    connectionString:
      process.env.DATABASE_URL ?? "postgresql://swarmattice:swarmattice@localhost:5432/swarmattice",
    max: Number(process.env.AUTH_DB_POOL_SIZE ?? 10),
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });

if (process.env.NODE_ENV !== "production") {
  globalForDatabase.swarmatticePgPool = database;
}

export async function pingDatabase() {
  await database.query("select 1");
}
