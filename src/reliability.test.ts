import { BadRecord, Pipeline, PipelineOptions } from "./index";

const boom = () => { throw new Error("boom"); };

function setup(options: PipelineOptions = {}) {
  const bad: BadRecord[] = [];
  const loaded: unknown[] = [];
  const pipeline = new Pipeline({ silent: true, onBadRecord: (b) => { bad.push(b); }, ...options });
  return { pipeline, bad, loaded, into: (batch: unknown[]) => { loaded.push(...batch); } };
}

describe("step retries and timeouts", () => {
  it("retries a transform, a filter and a load, and warns about each retry", async () => {
    const logger = { info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() };
    const failedOnce = new Set<string>();
    const failOnce = (step: string) => {
      if (failedOnce.has(step)) return;
      failedOnce.add(step);
      throw new Error(`${step} is down`);
    };
    const options = { retries: 2, delayMs: 0 };

    const result = await new Pipeline({ logger })
      .extract(() => [1])
      .transform((n) => { failOnce("api"); return n; }, options)
      .filter(() => { failOnce("lookup"); return true; }, options)
      .load(() => failOnce("db"), options)
      .run();

    expect(result.success).toBe(true);
    expect(result.stats.loaded).toBe(1);
    expect(logger.warn.mock.calls.flat()).toEqual([
      "transform step 1 failed, retry 1 of 2 in 0ms: api is down",
      "filter step 2 failed, retry 1 of 2 in 0ms: lookup is down",
      "load failed, retry 1 of 2 in 0ms: db is down",
    ]);
  });

  it("does not retry unless asked to", async () => {
    const load = jest.fn(boom);
    await new Pipeline({ silent: true }).extract(() => [1]).load(load).run();
    expect(load).toHaveBeenCalledTimes(1);
  });

  it("gives each load attempt the full batch", async () => {
    const seen: number[][] = [];
    const events: number[][] = [];

    const result = await new Pipeline({ silent: true })
      .extract(() => [1, 2, 3])
      .load((batch) => { seen.push(batch.splice(0)); if (seen.length === 1) boom(); }, { retries: 1, delayMs: 0 })
      .on("load", ({ batch }) => events.push(batch))
      .run();

    expect(seen).toEqual([[1, 2, 3], [1, 2, 3]]);
    expect(events).toEqual([[1, 2, 3]]);
    expect(result.stats.loaded).toBe(3);
  });

  it("fails the run when a step times out", async () => {
    const result = await new Pipeline({ silent: true })
      .extract(() => [1])
      .load((_batch, _ctx, _signal) => new Promise(() => {}), { timeoutMs: 5 })
      .run();

    expect(result.failedStep).toBe("load");
    expect(result.error?.message).toBe("Timed out after 5ms");
  });

  it("checks options when the step is added", () => {
    const source = new Pipeline().extract(() => [1]);
    expect(() => source.transform((n) => n, { retries: -1 })).toThrow(RangeError);
    expect(() => source.filter(() => true, { timeoutMs: 0 })).toThrow(RangeError);
    expect(() => source.load(() => {}, { delayMs: -1 })).toThrow(RangeError);
  });
});

describe("bad records", () => {
  it("sets aside records that fail in a transform or filter, and loads the rest", async () => {
    const { pipeline, bad, loaded, into } = setup();

    const result = await pipeline
      .extract(() => ['{"n":1}', "broken", '{"n":3}', "null"])
      .transform((text) => JSON.parse(text) as { n: number })
      .filter((row) => row.n > 0)
      .load(into)
      .run();

    expect(result.success).toBe(true);
    expect(loaded).toEqual([{ n: 1 }, { n: 3 }]);
    expect(bad.map((b) => [b.record, b.step])).toEqual([
      ["broken", "transform step 1"],
      [null, "filter step 2"],
    ]);
    expect(bad[0].error).toBeInstanceOf(SyntaxError);
    expect(bad[0].ctx.runId).toBe(result.runId);
    expect(result.stats).toEqual({ extracted: 4, transformed: 2, loaded: 2, failed: 2 });
  });

  it("sets aside every record of a batch that can't be loaded", async () => {
    const { pipeline, bad, loaded, into } = setup();

    const result = await pipeline
      .extract(() => [1, 2, 3, 4, 5])
      .load((batch) => { if (batch.includes(3)) boom(); into(batch); }, { batchSize: 2 })
      .run();

    expect(loaded).toEqual([1, 2, 5]);
    expect(bad.map((b) => b.record)).toEqual([3, 4]);
    expect(result.stats).toMatchObject({ loaded: 3, failed: 2 });
  });

  it("only sets a record aside once its retries are used up", async () => {
    const { pipeline, bad } = setup();
    const transform = jest.fn(boom);
    await pipeline.extract(() => [1]).transform(transform, { retries: 2, delayMs: 0 }).load(() => {}).run();
    expect(transform).toHaveBeenCalledTimes(3);
    expect(bad).toHaveLength(1);
  });

  it("ends the run when there are more bad records than allowed", async () => {
    const { pipeline, bad } = setup({ maxBadRecords: 2 });

    const result = await pipeline.extract(() => [1, 2, 3, 4, 5]).transform(boom).load(() => {}).run();

    expect(result.success).toBe(false);
    expect(result.failedStep).toBe("transform step 1");
    expect(result.error?.message).toBe("More than 2 bad records. Last error: boom");
    expect(bad).toHaveLength(3);
    expect(result.stats).toMatchObject({ extracted: 3, failed: 3 });
  });

  it("allows exactly the maximum", async () => {
    const { pipeline } = setup({ maxBadRecords: 2 });
    const result = await pipeline.extract(() => [1, 2]).transform(boom).load(() => {}).run();
    expect(result.success).toBe(true);
  });

  it("waits for the handler, and ends the run if it fails", async () => {
    const { pipeline } = setup({
      onBadRecord: async () => { await new Promise(setImmediate); throw new Error("disk full"); },
    });

    const result = await pipeline.extract(() => [1, 2]).transform(boom).load(() => {}).run();

    expect(result.failedStep).toBe("onBadRecord");
    expect(result.error?.message).toBe("disk full");
    expect(result.stats).toMatchObject({ extracted: 1, failed: 0 });
  });

  it.each([
    ["extract", (p: Pipeline) => p.extract(boom)],
    ["pipe step 1", (p: Pipeline) => p.extract(() => [1]).pipe(boom)],
  ])("still ends the run when %s fails", async (failedStep, build) => {
    const { pipeline, bad } = setup();
    const result = await build(pipeline).load(() => {}).run();
    expect(result.failedStep).toBe(failedStep);
    expect(bad).toEqual([]);
  });

  it("checks its options", () => {
    expect(() => new Pipeline({ maxBadRecords: 5 })).toThrow("needs an onBadRecord handler");
    expect(() => new Pipeline({ maxBadRecords: -1, onBadRecord: () => {} })).toThrow(RangeError);
  });
});

describe("isolateBadRecords", () => {
  const range = (n: number) => Array.from({ length: n }, (_, i) => i + 1);

  /** Loads batches that are saved completely or not at all, and fail if they hold a bad record. */
  function run(records: number[], isBad: (n: number) => boolean, options = {}, settings: PipelineOptions = {}) {
    const { pipeline, bad, loaded, into } = setup(settings);
    const load = jest.fn((batch: number[]) => {
      if (batch.some(isBad)) throw new Error("constraint failed");
      into(batch);
    });
    const events: number[][] = [];
    const result = pipeline
      .extract(() => records)
      .load(load, { batchSize: 100, isolateBadRecords: true, ...options })
      .on("load", ({ batch }) => events.push(batch))
      .run();
    return result.then((r) => ({ result: r, load, loaded, events, bad: bad.map((b) => b.record) }));
  }

  it("sets aside only the bad record, in few attempts", async () => {
    const { result, bad, loaded, load, events } = await run(range(100), (n) => n === 42);

    expect(result.success).toBe(true);
    expect(bad).toEqual([42]);
    expect(loaded).toEqual(range(100).filter((n) => n !== 42));
    expect(result.stats).toMatchObject({ loaded: 99, failed: 1 });
    expect(events.flat()).toEqual(loaded);
    expect(load.mock.calls.length).toBeLessThanOrEqual(15);
  });

  it("never loses or repeats a record, whichever ones are bad", async () => {
    for (let size = 1; size <= 9; size++) {
      for (let pattern = 0; pattern < 2 ** size; pattern++) {
        const isBad = (n: number) => ((pattern >> (n - 1)) & 1) === 1;
        const { bad, loaded, result } = await run(range(size), isBad);
        expect(bad).toEqual(range(size).filter(isBad));
        expect(loaded).toEqual(range(size).filter((n) => !isBad(n)));
        expect(result.stats).toMatchObject({ loaded: loaded.length, failed: bad.length });
      }
    }
  });

  it("carries on with the next batches", async () => {
    const { bad, loaded } = await run(range(10), (n) => n === 2, { batchSize: 4 });
    expect(bad).toEqual([2]);
    expect(loaded).toHaveLength(9);
  });

  it("retries the full batch and single records, but not the parts in between", async () => {
    const { load } = await run([1, 2, 3, 4], (n) => n === 4, { retries: 2, delayMs: 0 });
    const sizes = load.mock.calls.map(([batch]) => batch.length);
    expect(sizes).toEqual([4, 4, 4, 2, 2, 1, 1, 1, 1]);
  });

  it("stops trying once there are too many bad records", async () => {
    const { result, load, bad } = await run(range(100), () => true, {}, { maxBadRecords: 3 });
    expect(result.success).toBe(false);
    expect(result.failedStep).toBe("load");
    expect(bad).toHaveLength(4);
    expect(load.mock.calls.length).toBeLessThan(15);
  });

  it("does not split a batch that timed out", async () => {
    const { pipeline, bad } = setup();
    const load = jest.fn(() => new Promise<void>(() => {}));
    await pipeline.extract(() => [1, 2, 3]).load(load, { isolateBadRecords: true, timeoutMs: 5 }).run();
    expect(load).toHaveBeenCalledTimes(1);
    expect(bad).toHaveLength(3);
  });

  it("logs once that it is splitting a batch", async () => {
    const logger = { info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() };
    await run(range(8), (n) => n === 3, {}, { silent: false, logger });
    expect(logger.warn.mock.calls.flat()).toEqual([
      "load failed for 8 records, splitting them to find the bad ones: constraint failed",
    ]);
  });

  it("needs an onBadRecord handler", () => {
    const source = new Pipeline().extract(() => [1]);
    expect(() => source.load(() => {}, { isolateBadRecords: true })).toThrow("needs an onBadRecord handler");
  });
});
