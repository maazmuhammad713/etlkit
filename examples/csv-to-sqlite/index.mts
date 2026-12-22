import { appendFileSync, createReadStream, mkdirSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { Pipeline } from "etlkit";
import { toCustomer } from "./clean.mts";
import { parseCsv } from "./csv.mts";

const input = join(import.meta.dirname, "customers.csv");
const output = join(import.meta.dirname, "output");
const rejectedFile = join(output, "rejected.jsonl");

mkdirSync(output, { recursive: true });
writeFileSync(rejectedFile, "");

const db = new DatabaseSync(join(output, "customers.db"));
db.exec(`
  CREATE TABLE IF NOT EXISTS customers (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    country TEXT NOT NULL,
    signed_up TEXT NOT NULL,
    total_spent REAL NOT NULL
  )
`);
// Replacing existing rows makes a batch safe to load again, after a retry or on the next run.
const save = db.prepare("INSERT OR REPLACE INTO customers VALUES (?, ?, ?, ?, ?, ?)");

const seen = new Set<string>();

const pipeline = new Pipeline({
  onBadRecord: ({ record, error }) => {
    appendFileSync(rejectedFile, JSON.stringify({ reason: error.message, record }) + "\n");
  },
  maxBadRecords: 1000,
})
  .extract(() => parseCsv(createReadStream(input, "utf8")))
  .filter((row) => row.line > 1) // skip the header
  .transform(toCustomer)
  .filter((customer) => {
    // Keep the first customer with each email.
    if (seen.has(customer.email)) return false;
    seen.add(customer.email);
    return true;
  })
  .load(
    (customers) => {
      db.exec("BEGIN");
      try {
        for (const c of customers) save.run(c.id, c.name, c.email, c.country, c.signedUp, c.totalSpent);
        db.exec("COMMIT");
      } catch (err) {
        db.exec("ROLLBACK");
        throw err;
      }
    },
    { batchSize: 5, retries: 3 }, // retries help if another program has locked the database
  );

const result = await pipeline.run();

console.table(db.prepare("SELECT * FROM customers ORDER BY id").all());
console.log(`${result.stats.loaded} customers loaded`);
console.log(`${result.stats.failed} rows rejected, see ${relative(process.cwd(), rejectedFile)}`);
db.close();

if (!result.success) process.exitCode = 1;
