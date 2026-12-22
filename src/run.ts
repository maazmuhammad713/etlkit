import { randomUUID } from "crypto";
import { PipelineContext, PipelineStats } from "./types";

/** State of a single run, so one pipeline can be run many times, even concurrently. */
export class Run {
  readonly stats: PipelineStats = { extracted: 0, transformed: 0, loaded: 0, errors: 0 };
  readonly ctx: PipelineContext = {
    runId: randomUUID(),
    startedAt: new Date(),
    stats: this.stats,
    meta: {},
  };
  private readonly origins = new Map<unknown, string>();

  /**
   * Remembers which step an error came from. Errors travel through every later step
   * on their way out, so only the first step to report one is its origin.
   */
  blame(err: unknown, step: string): void {
    if (!this.origins.has(err)) this.origins.set(err, step);
  }

  originOf(err: unknown): string {
    return this.origins.get(err) ?? "unknown step";
  }

  async attempt<R>(step: string, fn: () => R | Promise<R>): Promise<R> {
    try {
      return await fn();
    } catch (err) {
      this.blame(err, step);
      throw err;
    }
  }
}

export function toError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err));
}
