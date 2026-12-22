# etlkit

A lightweight, extensible ETL framework for Node.js. Define extract, transform, and load pipelines with built-in logging, error handling, context, and events.

## Install

```bash
npm install etlkit
```

## Quick Start

```ts
import { Pipeline } from "etlkit";

interface User {
  name: string;
  email: string;
}

const pipeline = new Pipeline<User[]>();

pipeline
  .extract(async () => {
    return fetchUsers(); // returns an array of users
  })
  .transform(async (users) => {
    return users.map((u) => ({ ...u, name: u.name.trim() }));
  })
  .load(async (users) => {
    await db.users.insertMany(users);
  });

const result = await pipeline.run();
console.log(result);
// { runId: 'abc123', success: true, durationMs: 42, stats: { extracted: 10, ... } }
```

## Multiple Transforms

```ts
pipeline
  .extract(async () => fetchUsers())
  .transform(async (users) => users.map(trimNames))
  .transform(async (users) => users.map(normalizeEmails))
  .load(async (users) => db.save(users));
```

## Context

Every step receives a shared `ctx` object for tracking metadata and stats.

```ts
pipeline
  .extract(async (ctx) => {
    console.log(ctx.runId); // unique ID per run
    return fetchUsers();
  })
  .transform(async (users, ctx) => {
    ctx.meta.source = "users-api";
    ctx.meta.withEmail = users.filter((u) => u.email).length;
    return users;
  })
  .load(async (users, ctx) => {
    console.log(`${ctx.meta.withEmail} of ${ctx.stats.transformed} users have an email`);
    await db.save(users);
  });
```

`ctx.stats` is filled in for you after each step. Use `ctx.meta` for your own values.

## Events

```ts
pipeline
  .on("start",     ({ ctx }) => console.log(`Run ${ctx.runId} started`))
  .on("extract",   ({ data }) => console.log(`Extracted`, data))
  .on("transform", ({ data }) => console.log(`Transformed`, data))
  .on("load",      ({ ctx }) => console.log(`Loaded ${ctx.stats.loaded} records`))
  .on("finish",    ({ ctx }) => console.log(`Done in`, ctx))
  .on("error",     ({ error }) => console.error(`Failed:`, error));
```

Listeners only observe a run. If one throws or rejects, the error is logged as a warning and the run carries on.

## Error Handling

Errors thrown by your steps are caught and returned, so check `result.success`. The log message says which step failed. `run()` only rejects when the pipeline has no extract or load step.

```ts
const result = await pipeline.run();

if (!result.success) {
  console.error(result.error?.message);
}
```

## Options

```ts
const pipeline = new Pipeline({
  silent: true,       // disable all built-in logs
  logger: myLogger,   // provide your own logger ({ info, warn, error, debug })
});
```

## PipelineResult

```ts
{
  runId: string;
  success: boolean;
  durationMs: number;
  data?: T;
  error?: Error;
  stats: {
    extracted: number;
    transformed: number;
    loaded: number;
    errors: number;
  };
}
```

## License

MIT
