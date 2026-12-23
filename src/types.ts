import { RetryOptions } from "./retry";

export interface PipelineStats {
  /** Records read from the source. */
  extracted: number;
  /** Records that came out of the last step before load. */
  transformed: number;
  /** Records in batches that `load` finished without an error. */
  loaded: number;
  /** Records given to `onBadRecord` instead of continuing. */
  failed: number;
}

export interface PipelineContext {
  readonly runId: string;
  readonly startedAt: Date;
  /** Kept up to date while the pipeline runs. */
  readonly stats: Readonly<PipelineStats>;
  /** Free space for your own values, shared by every step of a run. */
  readonly meta: Record<string, unknown>;
}

type MaybePromise<T> = T | Promise<T>;

/** Anything records can be read from one by one: an array, a generator, a stream... */
export type Records<T> = Iterable<T> | AsyncIterable<T>;

export type ExtractFn<T> = (ctx: PipelineContext) => MaybePromise<Records<T>>;
export type TransformFn<In, Out> = (
  record: In,
  ctx: PipelineContext,
  signal?: AbortSignal,
) => MaybePromise<Out>;
export type FilterFn<T> = (
  record: T,
  ctx: PipelineContext,
  signal?: AbortSignal,
) => MaybePromise<boolean>;
export type PipeFn<In, Out> = (records: AsyncIterable<In>, ctx: PipelineContext) => AsyncIterable<Out>;
export type LoadFn<T> = (
  batch: T[],
  ctx: PipelineContext,
  signal?: AbortSignal,
) => MaybePromise<void>;

/** Steps don't retry and have no time limit unless you set these. */
export type StepOptions = RetryOptions;

export interface LoadOptions extends StepOptions {
  /** Most records passed to `load` at once. Defaults to 100. */
  batchSize?: number;
  /**
   * When a batch fails, split it to find the records that cause it, and load the rest.
   * Only use this if `load` saves all of a batch or none of it, or can safely repeat records.
   * Needs an `onBadRecord` handler.
   */
  isolateBadRecords?: boolean;
}

export interface BadRecord {
  /** The record as the failing step received it. */
  record: unknown;
  error: Error;
  step: string;
  ctx: PipelineContext;
}

export type BadRecordHandler = (bad: BadRecord) => unknown;

export interface PipelineEvents<T> {
  start: { ctx: PipelineContext };
  /** Fires after each batch is loaded. */
  load: { ctx: PipelineContext; batch: T[] };
  finish: { ctx: PipelineContext; durationMs: number };
  error: { ctx: PipelineContext; error: Error; failedStep: string };
}

export type PipelineEvent = keyof PipelineEvents<unknown>;
export type EventHandler<T, E extends PipelineEvent> = (payload: PipelineEvents<T>[E]) => unknown;

interface ResultBase {
  runId: string;
  durationMs: number;
  stats: PipelineStats;
}

export type PipelineResult =
  | (ResultBase & { success: true; error?: undefined; failedStep?: undefined })
  | (ResultBase & { success: false; error: Error; failedStep: string });
