# Migrating from version 1 to version 2

In version 1, every step received the whole dataset. In version 2, records stream through the steps one at a time, and `load` receives them in batches.

```ts
// Version 1
new Pipeline<User[]>()
  .extract(async () => fetchUsers())
  .transform(async (users) => users.map(trimName))
  .load(async (users) => db.insertMany(users));

// Version 2
new Pipeline()
  .extract(() => fetchUsers())
  .transform(trimName)
  .load((batch) => db.insertMany(batch));
```

| Version 1 | Version 2 |
| --- | --- |
| `new Pipeline<User[]>()` | `new Pipeline()`. The type comes from `extract`. |
| `extract` can return anything | It must return an iterable of records. Wrap a single record in an array. |
| `transform` receives all the data | It receives one record. Use `filter` to drop records and `pipe` to work across records. |
| `load` runs once with all the data | It runs once per batch, and not at all if there are no records. |
| Steps change the pipeline they're called on, in any order | `extract`, then `transform`, `filter` and `pipe`, then `load`. Each returns a new pipeline, so use the returned value. |
| `run()` rejects if `extract` or `load` is missing | A pipeline without them has no `run` method, which TypeScript reports. |
| `result.data` | Removed, because keeping every record would defeat streaming. Collect records in `load` if you need them. |
| `extract` and `transform` events | Removed. `load` fires after each batch. |
| `data` in event payloads | `batch` in `load` events only. |
| You can import files such as `etlkit/dist/pipeline` | Import everything from `etlkit`. |
| `stats.errors` | Removed. `success` says whether the run failed, and `stats.failed` counts records given to `onBadRecord`. |
| You can change `ctx.stats` | It's read-only. Use `ctx.meta` for your own values. |

New in results: `failedStep` names the step that failed.

## If a step needs all the data at once

To load everything in one call, as version 1 did, use an infinite batch size:

```ts
pipeline.load((users) => db.insertMany(users), { batchSize: Infinity });
```

To sort or otherwise work on the full dataset, collect it in `pipe`:

```ts
pipeline.pipe(async function* (users) {
  const all: User[] = [];
  for await (const user of users) all.push(user);
  yield* all.sort((a, b) => a.name.localeCompare(b.name));
});
```

Both keep the whole dataset in memory.
