export interface PipelineContext {
  runId: string;
  startedAt: Date;
  stats: {
    extracted: number;
    transformed: number;
    loaded: number;
    errors: number;
  };
  meta: Record<string, unknown>;
}

export type ExtractFn<T> = (ctx: PipelineContext) => Promise<T>;
export type TransformFn<T> = (data: T, ctx: PipelineContext) => Promise<T>;
export type LoadFn<T> = (data: T, ctx: PipelineContext) => Promise<void>;

export type PipelineEvent = "start" | "extract" | "transform" | "load" | "finish" | "error";

export interface PipelineEventPayload<T = unknown> {
  event: PipelineEvent;
  ctx: PipelineContext;
  data?: T;
  error?: Error;
}

export type EventHandler<T = unknown> = (payload: PipelineEventPayload<T>) => void;
