# etlkit

A small, typed ETL library for Node.js. Records stream through your extract, transform and load steps one at a time, so a dataset doesn't have to fit in memory. No runtime dependencies.

> This is the README for version 2, which is still in development. Moving from version 1? See [MIGRATION.md](MIGRATION.md).

## Install

```bash
npm install etlkit
```

## Quick start

```ts
import { Pipeline } from "etlkit";

const pipeline = new Pipeline()
  .extract(() => fetchUsers()) // an array, a generator or a stream of users
  .filter((user) => user.email !== "")
  .transform((user) => ({ id: user.id, email: user.email.toLowerCase() }))
  .load(async (batch) => {
    await db.insertMany(batch);
  }, { batchSize: 500 });

const result = await pipeline.run();
console.log(result.success, result.stats);
// true { extracted: 1200, transformed: 1150, loaded: 1150, errors: 0 }
```

TypeScript follows the record type from step to step. Here `batch` is `{ id: number; email: string }[]`, with no type annotations needed. A pipeline without a `load` step can't be run, and that's a compile error too.

## Steps

Each step function can be sync or async, and receives the run's [context](#context) as its last argument.

| Step | Receives | Returns |
| --- | --- | --- |
| `extract(fn)` | | An array, generator, stream or other iterable of records |
| `transform(fn)` | One record | The new record, of any type |
| `filter(fn)` | One record | `true` to keep it |
| `pipe(fn)` | The whole stream | A new stream |
| `load(fn, { batchSize })` | An array of up to `batchSize` records (default 100) | |

`transform`, `filter` and `pipe` can be used any number of times, in any order. They return a new pipeline and leave the original unchanged, so chain the calls or keep the returned value.

### Streaming a large source

Use an async generator to read a source piece by piece. The next batch isn't read until the current one is loaded.

```ts
import { createReadStream } from "fs";
import { createInterface } from "readline";
import { Pipeline } from "etlkit";

await new Pipeline()
  .extract(() => createInterface({ input: createReadStream("events.jsonl") }))
  .transform((line) => JSON.parse(line) as { type: string })
  .load((batch) => db.insertMany(batch))
  .run();
```

### Working on the whole stream

`pipe` covers what a one-in, one-out step can't do, such as splitting, grouping or limiting records.

```ts
new Pipeline()
  .extract(() => fetchOrders())
  .pipe(async function* (orders) {
    for await (const order of orders) yield* order.items;
  })
  .load((items) => db.insertMany(items));
```

## Results and errors

`run()` doesn't reject when a step fails. It returns a result that tells you what happened:

```ts
const result = await pipeline.run();

if (!result.success) {
  console.error(`${result.failedStep}: ${result.error.message}`);
  // transform step 2: Unexpected token...
}
```

| Field | Meaning |
| --- | --- |
| `runId` | Unique ID of this run |
| `success` | Whether every step finished |
| `durationMs` | How long the run took |
| `stats` | `extracted`, `transformed`, `loaded` and `errors` counts |
| `error`, `failedStep` | Set only when `success` is `false` |

The first error stops the run. Batches loaded before it **stay loaded**, and `stats.loaded` says how many records that was. If you need all or nothing, use a transaction in your own code, or make `load` safe to repeat.

## Context

Every step of a run shares one `ctx` object. It has the `runId`, `startedAt`, live `stats`, and `meta` for your own values.

```ts
new Pipeline()
  .extract((ctx) => {
    ctx.meta.source = "users-api";
    return fetchUsers();
  })
  .load(async (batch, ctx) => {
    await db.insertMany(batch);
    console.log(`${ctx.runId}: saved ${batch.length} users from ${ctx.meta.source}`);
  });
```

## Events

```ts
pipeline
  .on("start", ({ ctx }) => console.log(`Run ${ctx.runId} started`))
  .on("load", ({ batch, ctx }) => console.log(`+${batch.length}, ${ctx.stats.loaded} so far`))
  .on("finish", ({ durationMs }) => console.log(`Done in ${durationMs}ms`))
  .on("error", ({ error, failedStep }) => console.error(failedStep, error));
```

`load` fires after each batch. Listeners only observe a run: if one throws or rejects, the error is logged as a warning and the run carries on.

## Options

```ts
new Pipeline({ silent: true }); // turn off built-in logs
new Pipeline({ logger: myLogger }); // use your own { info, warn, error, debug }
```

## License

MIT
