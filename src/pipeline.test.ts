import { Pipeline, PipelineContext } from "./index";

const silent = () => new Pipeline({ silent: true });
const createLogger = () => ({ info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() });

async function* count(to: number) {
  for (let i = 1; i <= to; i++) yield i;
}

/** Runs a pipeline's records into an array. */
function collect<T>() {
  const items: T[] = [];
  return { items, into: async (batch: T[]) => { items.push(...batch); } };
}

describe("reading and transforming records", () => {
  it("runs each record through the steps in order", async () => {
    const out = collect<{ name: string }>();

    const result = await silent()
      .extract(async () => [{ name: "  Alice " }, { name: " BOB" }])
      .transform((u) => ({ name: u.name.trim() }))
      .transform(async (u) => ({ name: u.name.toLowerCase() }))
      .load(out.into)
      .run();

    expect(result.success).toBe(true);
    expect(out.items).toEqual([{ name: "alice" }, { name: "bob" }]);
  });

  it("lets a transform change the record type", async () => {
    const out = collect<{ id: number }>();

    await silent()
      .extract(() => ["1", "2"])
      .transform((text) => Number(text))
      .transform((id) => ({ id }))
      .load(out.into)
      .run();

    expect(out.items).toEqual([{ id: 1 }, { id: 2 }]);
  });

  it("checks types between steps", () => {
    const numbers = silent().extract(() => ["1"]).transform(Number);

    // @ts-expect-error records are numbers by now, not strings
    numbers.transform((n) => n.toUpperCase());
    // @ts-expect-error load receives numbers, not strings
    numbers.load(async (batch: string[]) => { batch.pop(); });
    // @ts-expect-error a pipeline without a load step cannot run
    expect(numbers.run).toBeUndefined();
  });

  it.each([
    ["an array", () => [1, 2, 3]],
    ["a set", () => new Set([1, 2, 3])],
    ["an async generator", () => count(3)],
    ["a promise of an async generator", async () => count(3)],
  ])("extracts from %s", async (_name, extract) => {
    const out = collect<number>();
    await silent().extract<number>(extract).load(out.into).run();
    expect(out.items).toEqual([1, 2, 3]);
  });

  it.each([["an object", { id: 1 }], ["a string", "abc"], ["nothing", undefined]])(
    "fails clearly when extract returns %s",
    async (_name, value) => {
      const result = await silent().extract(() => value as never).load(() => {}).run();

      expect(result.failedStep).toBe("extract");
      expect(result.error?.message).toContain("extract must return an array");
    },
  );

  it("filters records and narrows their type", async () => {
    const out = collect<string>();

    const result = await silent()
      .extract(() => ["a", null, "b"])
      .filter((v): v is string => v !== null)
      .filter(async (v) => v !== "b")
      .load(out.into)
      .run();

    expect(out.items).toEqual(["a"]);
    expect(result.stats).toEqual({ extracted: 3, transformed: 1, loaded: 1, errors: 0 });
  });

  it("can split records with pipe", async () => {
    const out = collect<string>();

    const result = await silent()
      .extract(() => ["a b", "c"])
      .pipe(async function* (lines) {
        for await (const line of lines) yield* line.split(" ");
      })
      .load(out.into)
      .run();

    expect(out.items).toEqual(["a", "b", "c"]);
    expect(result.stats).toMatchObject({ extracted: 2, transformed: 3, loaded: 3 });
  });

  it("does not change a builder when a step is added to it", async () => {
    const source = silent().extract(() => [1, 2]);
    const doubled = collect<number>();
    const plain = collect<number>();

    await source.transform((n) => n * 2).load(doubled.into).run();
    await source.load(plain.into).run();

    expect(doubled.items).toEqual([2, 4]);
    expect(plain.items).toEqual([1, 2]);
  });
});

describe("batches and streaming", () => {
  it("loads in batches, including a smaller last one", async () => {
    const sizes: number[] = [];

    const result = await silent()
      .extract(() => count(25))
      .load((batch) => { sizes.push(batch.length); }, { batchSize: 10 })
      .run();

    expect(sizes).toEqual([10, 10, 5]);
    expect(result.stats.loaded).toBe(25);
  });

  it("uses batches of 100 by default", async () => {
    const sizes: number[] = [];
    await silent().extract(() => count(150)).load((b) => { sizes.push(b.length); }).run();
    expect(sizes).toEqual([100, 50]);
  });

  it("loads everything at once with an infinite batch size", async () => {
    const load = jest.fn();
    await silent().extract(() => count(250)).load(load, { batchSize: Infinity }).run();
    expect(load).toHaveBeenCalledTimes(1);
  });

  it("does not call load when there are no records", async () => {
    const load = jest.fn();
    const result = await silent().extract(() => []).load(load).run();
    expect(result.success).toBe(true);
    expect(load).not.toHaveBeenCalled();
  });

  it.each([0, -1, 1.5, NaN])("rejects a batch size of %p", (batchSize) => {
    expect(() => silent().extract(() => [1]).load(() => {}, { batchSize })).toThrow(RangeError);
  });

  it("never reads more than one batch ahead of load", async () => {
    let read = 0;
    let loaded = 0;
    let furthestAhead = 0;

    await silent()
      .extract(async function* () {
        for (let i = 0; i < 1000; i++) {
          read++;
          furthestAhead = Math.max(furthestAhead, read - loaded);
          yield i;
        }
      })
      .transform((n) => n + 1)
      .load(async (batch) => {
        await new Promise((resolve) => setImmediate(resolve));
        loaded += batch.length;
      }, { batchSize: 10 })
      .run();

    expect(loaded).toBe(1000);
    expect(furthestAhead).toBe(10);
  });

  it("stops and closes the source when a pipe step ends early", async () => {
    const closed = jest.fn();

    const result = await silent()
      .extract(async function* () {
        try { for (let i = 0; ; i++) yield i; } finally { closed(); }
      })
      .pipe(async function* (records) {
        let taken = 0;
        for await (const record of records) {
          yield record;
          if (++taken === 3) return;
        }
      })
      .load(() => {})
      .run();

    expect(result.stats).toMatchObject({ extracted: 3, loaded: 3 });
    expect(closed).toHaveBeenCalledTimes(1);
  });
});

describe("failures", () => {
  const boom = () => { throw new Error("boom"); };

  it.each([
    ["extract", () => silent().extract(boom).load(() => {})],
    ["transform step 2", () => silent().extract(() => [1]).filter(() => true).transform(boom).transform((x) => x).load(() => {})],
    ["filter step 1", () => silent().extract(() => [1]).filter(boom).load(() => {})],
    ["pipe step 1", () => silent().extract(() => [1]).pipe(boom).load(() => {})],
    ["load", () => silent().extract(() => [1]).load(boom)],
  ])("reports the failed step: %s", async (failedStep, build) => {
    const result = await build().run();

    expect(result).toMatchObject({ success: false, failedStep, stats: { errors: 1 } });
    expect(result.error?.message).toBe("boom");
  });

  it("blames the source, not later steps, when it fails partway", async () => {
    const out = collect<number>();

    const result = await silent()
      .extract(async function* () { yield* count(3); boom(); })
      .pipe(async function* (records) { yield* records; })
      .load(out.into, { batchSize: 2 })
      .run();

    expect(result.failedStep).toBe("extract");
    expect(out.items).toEqual([1, 2]);
    expect(result.stats).toEqual({ extracted: 3, transformed: 3, loaded: 2, errors: 1 });
  });

  it("closes the source when load fails, and keeps the load error", async () => {
    const closed = jest.fn();

    const result = await silent()
      .extract(async function* () {
        try { yield* count(100); } finally { closed(); throw new Error("cleanup failed"); }
      })
      .transform((n) => n)
      .load(boom, { batchSize: 5 })
      .run();

    expect(closed).toHaveBeenCalledTimes(1);
    expect(result.error?.message).toBe("boom");
    expect(result.failedStep).toBe("load");
    expect(result.stats).toMatchObject({ extracted: 5, loaded: 0 });
  });

  it("turns thrown values that are not errors into errors", async () => {
    const result = await silent().extract(() => [1]).load(() => { throw "text"; }).run();
    expect(result.error).toEqual(new Error("text"));
    expect(result.failedStep).toBe("load");
  });

  it("logs the failed step", async () => {
    const logger = createLogger();
    const result = await new Pipeline({ logger }).extract(() => [1]).load(boom).run();
    expect(logger.error).toHaveBeenCalledWith(`Run ${result.runId} failed during load: boom`);
  });
});

describe("runs, context and events", () => {
  it("shares one context between the steps of a run", async () => {
    const seen = new Set<PipelineContext>();

    const result = await silent()
      .extract((ctx) => { seen.add(ctx); ctx.meta.source = "api"; return [1]; })
      .transform((n, ctx) => { seen.add(ctx); return n; })
      .filter((_n, ctx) => { seen.add(ctx); return true; })
      .pipe((records, ctx) => { seen.add(ctx); return records; })
      .load((_batch, ctx) => { seen.add(ctx); })
      .run();

    expect(seen.size).toBe(1);
    const [ctx] = seen;
    expect(ctx.runId).toBe(result.runId);
    expect(ctx.meta).toEqual({ source: "api" });
  });

  it("keeps concurrent runs separate", async () => {
    const pipeline = silent().extract(() => count(50)).load(() => {});
    const [a, b] = await Promise.all([pipeline.run(), pipeline.run()]);

    expect(a.runId).not.toBe(b.runId);
    expect(a.stats.loaded).toBe(50);
    expect(b.stats.loaded).toBe(50);
  });

  it("emits start, one load per batch, then finish", async () => {
    const fired: string[] = [];

    await silent()
      .extract(() => count(3))
      .load(() => {}, { batchSize: 2 })
      .on("start", () => fired.push("start"))
      .on("load", ({ batch }) => fired.push(`load ${batch}`))
      .on("finish", ({ ctx }) => fired.push(`finish ${ctx.stats.loaded}`))
      .on("error", () => fired.push("error"))
      .run();

    expect(fired).toEqual(["start", "load 1,2", "load 3", "finish 3"]);
  });

  it("emits error instead of finish when a step fails", async () => {
    const onError = jest.fn();
    const onFinish = jest.fn();

    await silent()
      .extract(() => [1])
      .load(() => { throw new Error("boom"); })
      .on("error", onError)
      .on("finish", onFinish)
      .run();

    expect(onError).toHaveBeenCalledWith(expect.objectContaining({ failedStep: "load", error: new Error("boom") }));
    expect(onFinish).not.toHaveBeenCalled();
  });

  it.each([
    ["throws", () => { throw new Error("listener bug"); }],
    ["rejects", async () => { throw new Error("listener bug"); }],
  ])("ignores a listener that %s, and still calls the others", async (_name, listener) => {
    const logger = createLogger();
    const second = jest.fn();
    const pipeline = new Pipeline({ logger }).extract(() => [1]).load(() => {});
    const events = ["start", "load", "finish"] as const;
    for (const event of events) pipeline.on(event, listener).on(event, second);

    const result = await pipeline.run();
    await new Promise((resolve) => setImmediate(resolve));

    expect(result.success).toBe(true);
    expect(second).toHaveBeenCalledTimes(events.length);
    for (const event of events) {
      expect(logger.warn).toHaveBeenCalledWith(`Listener for "${event}" failed: listener bug`);
    }
  });

  it("keeps the original error when an error listener throws", async () => {
    const result = await silent()
      .extract(() => { throw new Error("Source unavailable"); })
      .load(() => {})
      .on("error", () => { throw new Error("listener bug"); })
      .run();

    expect(result.error?.message).toBe("Source unavailable");
  });
});
