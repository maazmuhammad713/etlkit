import { Pipeline } from "./pipeline";

const users = [
  { id: 1, name: "  Alice  ", email: "ALICE@EXAMPLE.COM" },
  { id: 2, name: "  Bob  ", email: "BOB@EXAMPLE.COM" },
];

describe("Pipeline", () => {
  it("runs extract → transform → load in order", async () => {
    const loaded: typeof users = [];

    const result = await new Pipeline<typeof users>({ silent: true })
      .extract(async () => users)
      .transform(async (data) => data.map((u) => ({ ...u, name: u.name.trim() })))
      .load(async (data) => { loaded.push(...data); })
      .run();

    expect(result.success).toBe(true);
    expect(loaded).toHaveLength(2);
    expect(loaded[0].name).toBe("Alice");
    expect(loaded[1].name).toBe("Bob");
  });

  it("supports multiple transform steps", async () => {
    const loaded: typeof users = [];

    await new Pipeline<typeof users>({ silent: true })
      .extract(async () => users)
      .transform(async (data) => data.map((u) => ({ ...u, name: u.name.trim() })))
      .transform(async (data) => data.map((u) => ({ ...u, email: u.email.toLowerCase() })))
      .load(async (data) => { loaded.push(...data); })
      .run();

    expect(loaded[0].email).toBe("alice@example.com");
    expect(loaded[1].email).toBe("bob@example.com");
  });

  it("passes context through steps and tracks stats", async () => {
    let capturedRunId = "";

    const result = await new Pipeline<typeof users>({ silent: true })
      .extract(async (ctx) => { capturedRunId = ctx.runId; return users; })
      .transform(async (data, ctx) => { ctx.meta.note = "transformed"; return data; })
      .load(async () => {})
      .run();

    expect(result.runId).toBe(capturedRunId);
    expect(result.stats.extracted).toBe(2);
    expect(result.stats.loaded).toBe(2);
  });

  it("returns success=false and captures error on failure", async () => {
    const result = await new Pipeline<typeof users>({ silent: true })
      .extract(async () => { throw new Error("Source unavailable"); })
      .load(async () => {})
      .run();

    expect(result.success).toBe(false);
    expect(result.error?.message).toBe("Source unavailable");
    expect(result.stats.errors).toBe(1);
  });

  it("emits start, extract, transform, load, and finish events", async () => {
    const fired: string[] = [];

    await new Pipeline<typeof users>({ silent: true })
      .extract(async () => users)
      .transform(async (data) => data)
      .load(async () => {})
      .on("start", () => fired.push("start"))
      .on("extract", () => fired.push("extract"))
      .on("transform", () => fired.push("transform"))
      .on("load", () => fired.push("load"))
      .on("finish", () => fired.push("finish"))
      .run();

    expect(fired).toEqual(["start", "extract", "transform", "load", "finish"]);
  });

  it("emits error event on failure", async () => {
    let errorFired = false;

    await new Pipeline({ silent: true })
      .extract(async () => { throw new Error("fail"); })
      .load(async () => {})
      .on("error", () => { errorFired = true; })
      .run();

    expect(errorFired).toBe(true);
  });

  it("throws if extract step is missing", async () => {
    await expect(
      new Pipeline({ silent: true }).load(async () => {}).run()
    ).rejects.toThrow("extract");
  });

  it("throws if load step is missing", async () => {
    await expect(
      new Pipeline({ silent: true }).extract(async () => []).run()
    ).rejects.toThrow("load");
  });

  it("includes durationMs in result", async () => {
    const result = await new Pipeline<number[]>({ silent: true })
      .extract(async () => [1, 2, 3])
      .load(async () => {})
      .run();

    expect(result.durationMs).toBeGreaterThanOrEqual(0);
  });

  it("each run gets a unique runId", async () => {
    const pipeline = new Pipeline<number[]>({ silent: true })
      .extract(async () => [1])
      .load(async () => {});

    const r1 = await pipeline.run();
    const r2 = await pipeline.run();

    expect(r1.runId).not.toBe(r2.runId);
  });

  describe("listener errors", () => {
    const createLogger = () => ({
      info: jest.fn(),
      warn: jest.fn(),
      error: jest.fn(),
      debug: jest.fn(),
    });

    it("keeps a run successful when a listener throws after load", async () => {
      const logger = createLogger();
      const loaded: number[] = [];

      const result = await new Pipeline<number[]>({ logger })
        .extract(async () => [1, 2, 3])
        .load(async (data) => { loaded.push(...data); })
        .on("finish", () => { throw new Error("listener bug"); })
        .run();

      expect(loaded).toEqual([1, 2, 3]);
      expect(result.success).toBe(true);
      expect(result.stats.errors).toBe(0);
      expect(logger.warn).toHaveBeenCalledWith('Listener for "finish" failed: listener bug');
    });

    it("does not reject when a start listener throws", async () => {
      const result = await new Pipeline<number[]>({ silent: true })
        .extract(async () => [1])
        .load(async () => {})
        .on("start", () => { throw new Error("listener bug"); })
        .run();

      expect(result.success).toBe(true);
    });

    it("returns the original error when an error listener throws", async () => {
      const result = await new Pipeline<number[]>({ silent: true })
        .extract(async () => { throw new Error("Source unavailable"); })
        .load(async () => {})
        .on("error", () => { throw new Error("listener bug"); })
        .run();

      expect(result.success).toBe(false);
      expect(result.error?.message).toBe("Source unavailable");
    });

    it("catches rejections from async listeners", async () => {
      const logger = createLogger();

      const result = await new Pipeline<number[]>({ logger })
        .extract(async () => [1])
        .load(async () => {})
        .on("finish", async () => { throw new Error("async listener bug"); })
        .run();
      await new Promise((resolve) => setImmediate(resolve));

      expect(result.success).toBe(true);
      expect(logger.warn).toHaveBeenCalledWith('Listener for "finish" failed: async listener bug');
    });

    it("still calls the remaining listeners when one throws", async () => {
      const second = jest.fn();

      await new Pipeline<number[]>({ silent: true })
        .extract(async () => [1])
        .load(async () => {})
        .on("load", () => { throw new Error("listener bug"); })
        .on("load", second)
        .run();

      expect(second).toHaveBeenCalledTimes(1);
    });
  });

  it.each([
    ["extract", "extract"],
    ["transform", "transform step 2/2"],
    ["load", "load"],
  ])("logs which step failed (%s)", async (failing, label) => {
    const logger = { info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() };
    const failIf = (step: string) => {
      if (step === failing) throw new Error("boom");
    };

    const result = await new Pipeline<number[]>({ logger })
      .extract(async () => { failIf("extract"); return [1]; })
      .transform(async (data) => data)
      .transform(async (data) => { failIf("transform"); return data; })
      .load(async () => { failIf("load"); })
      .run();

    expect(result.error?.message).toBe("boom");
    expect(logger.error).toHaveBeenCalledWith(`Run ${result.runId} failed during ${label}: boom`);
  });
});
