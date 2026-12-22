import { randomUUID } from "crypto";
import {
  ExtractFn,
  TransformFn,
  LoadFn,
  PipelineContext,
  PipelineEvent,
  PipelineEventPayload,
  EventHandler,
} from "./types";
import { Logger, defaultLogger } from "./logger";

export interface PipelineOptions {
  logger?: Logger;
  silent?: boolean;
}

export interface PipelineResult<T> {
  runId: string;
  success: boolean;
  durationMs: number;
  data?: T;
  error?: Error;
  stats: PipelineContext["stats"];
}

function toError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err));
}

export class Pipeline<T = unknown> {
  private extractFn?: ExtractFn<T>;
  private transformFns: TransformFn<T>[] = [];
  private loadFn?: LoadFn<T>;
  private listeners: Map<PipelineEvent, EventHandler<T>[]> = new Map();
  private logger: Logger;

  constructor(options: PipelineOptions = {}) {
    this.logger = options.silent ? { info: () => {}, warn: () => {}, error: () => {}, debug: () => {} } : (options.logger ?? defaultLogger);
  }

  extract(fn: ExtractFn<T>): this {
    this.extractFn = fn;
    return this;
  }

  transform(fn: TransformFn<T>): this {
    this.transformFns.push(fn);
    return this;
  }

  load(fn: LoadFn<T>): this {
    this.loadFn = fn;
    return this;
  }

  on(event: PipelineEvent, handler: EventHandler<T>): this {
    const handlers = this.listeners.get(event) ?? [];
    handlers.push(handler);
    this.listeners.set(event, handlers);
    return this;
  }

  async run(): Promise<PipelineResult<T>> {
    if (!this.extractFn) throw new Error("Pipeline requires an extract step.");
    if (!this.loadFn) throw new Error("Pipeline requires a load step.");

    const ctx: PipelineContext = {
      runId: randomUUID(),
      startedAt: new Date(),
      stats: { extracted: 0, transformed: 0, loaded: 0, errors: 0 },
      meta: {},
    };

    const startTime = Date.now();
    let currentStep = "extract";
    this.emit("start", ctx);
    this.logger.info(`Run ${ctx.runId} started`);

    try {
      // Extract
      this.logger.info("Extracting...");
      const extracted = await this.extractFn(ctx);
      ctx.stats.extracted = Array.isArray(extracted) ? extracted.length : 1;
      this.emit("extract", ctx, extracted);
      this.logger.info(`Extracted ${ctx.stats.extracted} record(s)`);

      // Transform
      let data = extracted;
      for (let i = 0; i < this.transformFns.length; i++) {
        currentStep = `transform step ${i + 1}/${this.transformFns.length}`;
        this.logger.info(`Transforming (step ${i + 1}/${this.transformFns.length})...`);
        data = await this.transformFns[i](data, ctx);
        ctx.stats.transformed = Array.isArray(data) ? data.length : 1;
        this.emit("transform", ctx, data);
      }

      // Load
      currentStep = "load";
      this.logger.info("Loading...");
      await this.loadFn(data, ctx);
      if (ctx.stats.loaded === 0) {
        ctx.stats.loaded = Array.isArray(data) ? data.length : 1;
      }
      this.emit("load", ctx, data);
      this.logger.info(`Loaded ${ctx.stats.loaded} record(s)`);

      const durationMs = Date.now() - startTime;
      this.logger.info(`Run ${ctx.runId} finished in ${durationMs}ms`);
      this.emit("finish", ctx, data);

      return { runId: ctx.runId, success: true, durationMs, data, stats: ctx.stats };
    } catch (err) {
      const error = toError(err);
      ctx.stats.errors++;
      this.logger.error(`Run ${ctx.runId} failed during ${currentStep}: ${error.message}`);
      this.emit("error", ctx, undefined, error);

      return {
        runId: ctx.runId,
        success: false,
        durationMs: Date.now() - startTime,
        error,
        stats: ctx.stats,
      };
    }
  }

  private emit(event: PipelineEvent, ctx: PipelineContext, data?: T, error?: Error): void {
    const payload: PipelineEventPayload<T> = { event, ctx, data, error };
    const onFailure = (err: unknown) =>
      this.logger.warn(`Listener for "${event}" failed: ${toError(err).message}`);

    // Listeners only observe a run, so their failures must never change its outcome.
    for (const handler of this.listeners.get(event) ?? []) {
      try {
        // Handlers are typed as returning void, but async functions are allowed too.
        Promise.resolve(handler(payload)).catch(onFailure);
      } catch (err) {
        onFailure(err);
      }
    }
  }
}
