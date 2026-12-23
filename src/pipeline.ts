import {
  BadRecordHandler,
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
  StepOptions,
  TransformFn,
} from "./types";
import { Logger, defaultLogger, silentLogger } from "./logger";
import { checkRetryOptions, TimeoutError } from "./retry";
import { Run, RunSettings, toError } from "./run";

const DEFAULT_BATCH_SIZE = 100;

export interface PipelineOptions {
  logger?: Logger;
  silent?: boolean;
  /**
   * Receives records that a `transform`, `filter` or `load` step failed on, so the run can
   * go on without them. Without it, the first error ends the run.
   */
  onBadRecord?: BadRecordHandler;
  /** Ends the run once there are more bad records than this. No limit by default. */
  maxBadRecords?: number;
}

/** Starts reading records for one run. Nothing is read until the result is iterated. */
type Open<T> = (run: Run) => AsyncIterable<T>;

/** The start of every pipeline. Call `extract` to say where records come from. */
export class Pipeline {
  private readonly settings: RunSettings;

  constructor(options: PipelineOptions = {}) {
    const { onBadRecord, maxBadRecords = Infinity } = options;
    if (!(maxBadRecords >= 0)) {
      throw new RangeError(`maxBadRecords must be 0 or more, got ${maxBadRecords}.`);
    }
    if (options.maxBadRecords !== undefined && !onBadRecord) {
      throw new TypeError("maxBadRecords needs an onBadRecord handler to receive the records.");
    }
    this.settings = {
      logger: options.silent ? silentLogger : (options.logger ?? defaultLogger),
      onBadRecord,
      maxBadRecords,
    };
  }

  extract<T>(fn: ExtractFn<T>): PipelineBuilder<T> {
    return new PipelineBuilder<T>(this.settings, async function* (run) {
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
    private readonly settings: RunSettings,
    private readonly open: Open<T>,
    private readonly stepCount = 0,
  ) {}

  /** Turns each record into another one, which may have a different type. */
  transform<Out>(fn: TransformFn<T, Out>, options: StepOptions = {}): PipelineBuilder<Out> {
    checkRetryOptions(options);
    return this.addStep("transform", async function* (records, run, step): AsyncGenerator<Out> {
      for await (const record of records) {
        const outcome = await run.attempt(step, options, (signal) => fn(record, run.ctx, signal));
        if (outcome.ok) yield outcome.value;
        else await run.giveUp(step, [record], outcome.error);
      }
    });
  }

  /** Keeps only the records for which `fn` returns true. */
  filter<Out extends T>(
    fn: (record: T, ctx: PipelineContext, signal?: AbortSignal) => record is Out,
    options?: StepOptions,
  ): PipelineBuilder<Out>;
  filter(fn: FilterFn<T>, options?: StepOptions): PipelineBuilder<T>;
  filter(fn: FilterFn<T>, options: StepOptions = {}): PipelineBuilder<T> {
    checkRetryOptions(options);
    return this.addStep("filter", async function* (records, run, step): AsyncGenerator<T> {
      for await (const record of records) {
        const outcome = await run.attempt(step, options, (signal) => fn(record, run.ctx, signal));
        if (!outcome.ok) await run.giveUp(step, [record], outcome.error);
        else if (outcome.value) yield record;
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
    checkRetryOptions(options);
    const batchSize = options.batchSize ?? DEFAULT_BATCH_SIZE;
    if (batchSize !== Infinity && !(Number.isInteger(batchSize) && batchSize > 0)) {
      throw new RangeError(`batchSize must be a positive whole number or Infinity, got ${batchSize}.`);
    }
    if (options.isolateBadRecords && !this.settings.onBadRecord) {
      throw new TypeError("isolateBadRecords needs an onBadRecord handler to receive the records.");
    }
    return new RunnablePipeline<T>(this.settings, this.open, fn, batchSize, options);
  }

  private addStep<Out>(
    kind: string,
    apply: (records: AsyncIterable<T>, run: Run, step: string) => AsyncIterable<Out>,
  ): PipelineBuilder<Out> {
    const position = this.stepCount + 1;
    const step = `${kind} step ${position}`;
    return new PipelineBuilder<Out>(this.settings, (run) => apply(this.open(run), run, step), position);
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
    private readonly settings: RunSettings,
    private readonly open: Open<T>,
    private readonly loadFn: LoadFn<T>,
    private readonly batchSize: number,
    private readonly options: LoadOptions,
  ) {}

  on<E extends PipelineEvent>(event: E, handler: EventHandler<T, E>): this {
    this.listeners[event].push(handler);
    return this;
  }

  /** Never rejects because of a failing step: check `success` on the result. */
  async run(): Promise<PipelineResult> {
    const run = new Run(this.settings);
    const { ctx, stats } = run;
    const { logger } = this.settings;
    const startTime = Date.now();

    logger.info(`Run ${ctx.runId} started`);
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
      logger.error(`Run ${ctx.runId} failed during ${failedStep}: ${error.message}`);
      this.emit("error", { ctx, error, failedStep });
      return { runId: ctx.runId, success: false, durationMs, stats, error, failedStep };
    }

    const durationMs = Date.now() - startTime;
    logger.info(
      `Run ${ctx.runId} finished in ${durationMs}ms (${stats.extracted} extracted, ${stats.loaded} loaded, ${stats.failed} failed)`,
    );
    this.emit("finish", { ctx, durationMs });
    return { runId: ctx.runId, success: true, durationMs, stats };
  }

  private async loadBatch(batch: T[], run: Run, options: LoadOptions = this.options): Promise<void> {
    // Each attempt gets its own copy, so a `load` that empties its batch can still be retried.
    const outcome = await run.attempt("load", options, (signal) => this.loadFn([...batch], run.ctx, signal));
    if (outcome.ok) {
      run.stats.loaded += batch.length;
      this.emit("load", { ctx: run.ctx, batch });
      return;
    }

    // A timeout says the destination is slow, not that a record is bad, so more attempts won't help.
    const canSplit = options.isolateBadRecords && batch.length > 1 && !(outcome.error instanceof TimeoutError);
    if (!canSplit) return run.giveUp("load", batch, outcome.error);

    if (options === this.options) {
      this.settings.logger.warn(
        `load failed for ${batch.length} records, splitting them to find the bad ones: ${toError(outcome.error).message}`,
      );
    }
    const middle = Math.ceil(batch.length / 2);
    for (const part of [batch.slice(0, middle), batch.slice(middle)]) {
      // Splitting is itself another attempt, so only single records are worth retrying.
      await this.loadBatch(part, run, part.length === 1 ? this.options : { ...this.options, retries: 0 });
    }
  }

  private emit<E extends PipelineEvent>(event: E, payload: PipelineEvents<T>[E]): void {
    const onFailure = (err: unknown) =>
      this.settings.logger.warn(`Listener for "${event}" failed: ${toError(err).message}`);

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
