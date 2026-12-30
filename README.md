# etlkit

[![npm version](https://img.shields.io/npm/v/etlkit)](https://www.npmjs.com/package/etlkit)
[![CI](https://github.com/maazmuhammad713/etlkit/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/maazmuhammad713/etlkit/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/github/license/maazmuhammad713/etlkit)](LICENSE)
[![Pull requests welcome](https://img.shields.io/badge/PRs-welcome-brightgreen)](CONTRIBUTING.md)

A small, typed ETL library for Node.js. Records stream through your extract, transform and load steps one at a time, so a dataset doesn't have to fit in memory. No runtime dependencies.

[npm package](https://www.npmjs.com/package/etlkit) · [Examples](#examples) · [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md)

## Install

```bash
npm install etlkit
```

Tested on Node 22, 24 and 26. Moving from version 1? See the [migration guide](MIGRATION.md).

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
// true { extracted: 1200, transformed: 1150, loaded: 1150, failed: 0 }
```

TypeScript follows the record type from step to step. Here `batch` is `{ id: number; email: string }[]`, with no type annotations needed. A pipeline without a `load` step can't be run, and that's a compile error too.

## Examples

- [CSV to SQLite](examples/csv-to-sqlite) cleans a messy customer list, loads it into a database, and saves the broken rows with the reason each one failed.
- [Paginated API](examples/paginated-api) reads every page from a local HTTP server, retrying temporary failures, and saves the cleaned records to a JSON file.

To run them, you need Node 22.18 or later:

```bash
git clone https://github.com/maazmuhammad713/etlkit.git
cd etlkit
npm install
npm run example
npm run example:paginated-api
```

## Steps

Each step function can be sync or async, and receives the run's [context](#context) after its data.

| Step | Receives | Returns |
| --- | --- | --- |
| `extract(fn)` | | An array, generator, stream or other iterable of records |
| `transform(fn)` | One record | The new record, of any type |
| `filter(fn)` | One record | `true` to keep it |
| `pipe(fn)` | The whole stream | A new stream |
| `load(fn, options)` | An array of up to `batchSize` records (default 100) | |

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
| `stats` | `extracted`, `transformed`, `loaded` and `failed` counts |
| `error`, `failedStep` | Set only when `success` is `false` |

Unless you [handle bad records](#bad-records), the first error stops the run. Batches loaded before it **stay loaded**, and `stats.loaded` says how many records that was. If you need all or nothing, use a transaction in your own code, or make `load` safe to repeat.

## Retries and timeouts

`transform`, `filter` and `load` can retry when they fail, and limit how long each attempt takes:

```ts
new Pipeline()
  .extract(() => fetchUsers())
  .load((batch, ctx, signal) => postUsers(batch, { signal }), {
    retries: 3, // up to 4 attempts in total
    timeoutMs: 5_000, // per attempt
  });
```

| Option | Meaning |
| --- | --- |
| `retries` | Extra attempts after the first. Default 0. |
| `delayMs` | Wait before the first retry, doubling each time and partly random. Default 200. |
| `maxDelayMs` | Longest wait between attempts. Default 30,000. |
| `timeoutMs` | Time limit for each attempt. No limit by default. |
| `shouldRetry(error)` | Return `false` for errors that trying again can't fix. |

- **Make `load` safe to repeat** before you retry it, for example with an upsert. A failed attempt may have written some records already.
- **Pass `signal` on** to whatever does the work. A timeout aborts it, but code that ignores it keeps running in the background. It's `undefined` when there's no `timeoutMs`.

A source can't be restarted halfway through, so `extract` has no retry options. Use the `retry` function around each request instead. It takes the same options, with 3 retries by default.

```ts
import { Pipeline, retry } from "etlkit";

new Pipeline().extract(async function* () {
  for (let page = 1; ; page++) {
    const users = await retry(() => fetchPage(page));
    if (users.length === 0) return;
    yield* users;
  }
});
```

See [examples/paginated-api](examples/paginated-api) for a runnable pipeline that does this against a local HTTP server.

## Bad records

By default, one broken record stops the run. Add `onBadRecord` to set broken records aside and carry on:

```ts
const pipeline = new Pipeline({
  onBadRecord: async ({ record, error, step }) => {
    await saveForLater({ record, step, reason: error.message });
  },
  maxBadRecords: 100, // stop if there are more, because something bigger is probably wrong
});
```

- It covers `transform`, `filter` and `load`, once any retries are used up. Errors in `extract` and `pipe` still stop the run.
- `record` is the value the failing step received.
- When `load` fails, every record in that batch is set aside, unless you use [`isolateBadRecords`](#finding-the-bad-record-in-a-batch).
- A run that sets records aside still has `success: true`, so check `stats.failed`.
- If `onBadRecord` itself fails, the run stops, so no record is lost silently.

### Finding the bad record in a batch

With `isolateBadRecords`, etlkit splits a failed batch in half until only the records that really fail are left, and loads the others. One bad record in a batch of 100 takes about 14 extra calls to `load`.

```ts
const pipeline = new Pipeline({
  onBadRecord: ({ record, error }) => saveForLater({ record, reason: error.message }),
  maxBadRecords: 100,
})
  .extract(() => fetchUsers())
  .load((batch) => db.insertMany(batch), { isolateBadRecords: true });
```

- **Only use it if a failed `load` saves nothing**, for example because it runs in a transaction, or if loading a record twice does no harm. Otherwise, records can be saved twice.
- **Set `maxBadRecords` too.** If the database is down, every record fails, and the limit stops the run early.
- `retries` applies to the full batch and then to single records, not to the parts in between.
- A batch that times out isn't split. It's set aside whole, because the problem is probably not a record.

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

## Contributing

Bug reports, ideas and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) explains how to set up the project and send a change. To report a bug or suggest a feature, [open an issue](https://github.com/maazmuhammad713/etlkit/issues/new/choose).

## License

[MIT](LICENSE)
