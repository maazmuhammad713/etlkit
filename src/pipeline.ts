import {
  EventHandler,
  ExtractFn,
  FilterFn,
  LoadFn,
  LoadOptions,
  PipeFn,
  PipelineContext,
  PipelineEvent,
  PipelineEvents,
  PipelineResult,
  Records,
  TransformFn,
} from "./types";
import { Logger, defaultLogger, silentLogger } from "./logger";
import { Run, toError } from "./run";

const DEFAULT_BATCH_SIZE = 100;

export interface PipelineOptions {
  logger?: Logger;
  silent?: boolean;
}

/** Starts reading records for one run. Nothing is read until the result is iterated. */
type Open<T> = (run: Run) => AsyncIterable<T>;

/** The start of every pipeline. Call `extract` to say where records come from. */
export class Pipeline {
  private readonly logger: Logger;

  constructor(options: PipelineOptions = {}) {
    this.logger = options.silent ? silentLogger : (options.logger ?? defaultLogger);
  }

  extract<T>(fn: ExtractFn<T>): PipelineBuilder<T> {
    return new PipelineBuilder<T>(this.logger, async function* (run) {
      try {
        const records = await fn(run.ctx);
        assertRecords(records);
        for await (const record of records) {
          run.stats.extracted++;
          yield record;
        }
      } catch (err) {
        run.blame(err, "extract");
        throw err;
      }
    });
  }
}

/**
 * A pipeline that still needs a `load` step. Each method returns a new builder and
 * leaves this one unchanged, which is what lets a step change the record type.
 */
export class PipelineBuilder<T> {
  /** @internal */
  constructor(
    private readonly logger: Logger,
    private readonly open: Open<T>,
    private readonly stepCount = 0,
  ) {}

  /** Turns each record into another one, which may have a different type. */
  transform<Out>(fn: TransformFn<T, Out>): PipelineBuilder<Out> {
    return this.addStep("transform", async function* (records, run, step): AsyncGenerator<Out> {
      for await (const record of records) {
        yield await run.attempt(step, () => fn(record, run.ctx));
      }
    });
  }

  /** Keeps only the records for which `fn` returns true. */
  filter<Out extends T>(fn: (record: T, ctx: PipelineContext) => record is Out): PipelineBuilder<Out>;
  filter(fn: FilterFn<T>): PipelineBuilder<T>;
  filter(fn: FilterFn<T>): PipelineBuilder<T> {
    return this.addStep("filter", async function* (records, run, step): AsyncGenerator<T> {
      for await (const record of records) {
        if (await run.attempt(step, () => fn(record, run.ctx))) yield record;
      }
    });
  }

  /** Works on the whole stream: split, merge, group or limit records. */
  pipe<Out>(fn: PipeFn<T, Out>): PipelineBuilder<Out> {
    return this.addStep("pipe", async function* (records, run, step): AsyncGenerator<Out> {
      try {
        yield* fn(records, run.ctx);
      } catch (err) {
        run.blame(err, step);
        throw err;
      }
    });
  }

  /** Writes records in batches. The next batch is not read until `fn` is done. */
  load(fn: LoadFn<T>, options: LoadOptions = {}): RunnablePipeline<T> {
    const batchSize = options.batchSize ?? DEFAULT_BATCH_SIZE;
    if (batchSize !== Infinity && !(Number.isInteger(batchSize) && batchSize > 0)) {
      throw new RangeError(`batchSize must be a positive whole number or Infinity, got ${batchSize}.`);
    }
    return new RunnablePipeline<T>(this.logger, this.open, fn, batchSize);
  }

  private addStep<Out>(
    kind: string,
    apply: (records: AsyncIterable<T>, run: Run, step: string) => AsyncIterable<Out>,
  ): PipelineBuilder<Out> {
    const position = this.stepCount + 1;
    const step = `${kind} step ${position}`;
    return new PipelineBuilder<Out>(this.logger, (run) => apply(this.open(run), run, step), position);
  }
}

/** A complete pipeline. It can be run any number of times. */
export class RunnablePipeline<T> {
  private readonly listeners: { [E in PipelineEvent]: EventHandler<T, E>[] } = {
    start: [],
    load: [],
    finish: [],
    error: [],
  };

  /** @internal */
  constructor(
    private readonly logger: Logger,
    private readonly open: Open<T>,
    private readonly loadFn: LoadFn<T>,
    private readonly batchSize: number,
  ) {}

  on<E extends PipelineEvent>(event: E, handler: EventHandler<T, E>): this {
    this.listeners[event].push(handler);
    return this;
  }

  /** Never rejects because of a failing step: check `success` on the result. */
  async run(): Promise<PipelineResult> {
    const run = new Run();
    const { ctx, stats } = run;
    const startTime = Date.now();

    this.logger.info(`Run ${ctx.runId} started`);
    this.emit("start", { ctx });

    try {
      let batch: T[] = [];
      for await (const record of this.open(run)) {
        stats.transformed++;
        batch.push(record);
        if (batch.length >= this.batchSize) {
          await this.loadBatch(batch, run);
          batch = [];
        }
      }
      if (batch.length > 0) await this.loadBatch(batch, run);
    } catch (err) {
      const error = toError(err);
      const failedStep = run.originOf(err);
      const durationMs = Date.now() - startTime;
      stats.errors++;
      this.logger.error(`Run ${ctx.runId} failed during ${failedStep}: ${error.message}`);
      this.emit("error", { ctx, error, failedStep });
      return { runId: ctx.runId, success: false, durationMs, stats, error, failedStep };
    }

    const durationMs = Date.now() - startTime;
    this.logger.info(
      `Run ${ctx.runId} finished in ${durationMs}ms (${stats.extracted} extracted, ${stats.loaded} loaded)`,
    );
    this.emit("finish", { ctx, durationMs });
    return { runId: ctx.runId, success: true, durationMs, stats };
  }

  private async loadBatch(batch: T[], run: Run): Promise<void> {
    // Counted up front in case `load` empties the array it is given.
    const size = batch.length;
    await run.attempt("load", () => this.loadFn(batch, run.ctx));
    run.stats.loaded += size;
    this.emit("load", { ctx: run.ctx, batch });
  }

  private emit<E extends PipelineEvent>(event: E, payload: PipelineEvents<T>[E]): void {
    const onFailure = (err: unknown) =>
      this.logger.warn(`Listener for "${event}" failed: ${toError(err).message}`);

    // Listeners only observe a run, so their failures must never change its outcome.
    for (const handler of this.listeners[event]) {
      try {
        Promise.resolve(handler(payload)).catch(onFailure);
      } catch (err) {
        onFailure(err);
      }
    }
  }
}

function assertRecords(value: unknown): asserts value is Records<unknown> {
  const isRecords =
    typeof value === "object" &&
    value !== null &&
    (Symbol.asyncIterator in value || Symbol.iterator in value);
  if (!isRecords) {
    throw new TypeError(
      "extract must return an array, a generator or another iterable of records. Wrap a single record in an array.",
    );
  }
}
