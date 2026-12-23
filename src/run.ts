import { randomUUID } from "crypto";
import { Logger } from "./logger";
import { Attempt, runAttempts } from "./retry";
import { BadRecordHandler, PipelineContext, PipelineStats, StepOptions } from "./types";

export interface RunSettings {
  logger: Logger;
  onBadRecord?: BadRecordHandler;
  maxBadRecords: number;
}

type Outcome<R> = { ok: true; value: R } | { ok: false; error: unknown };

/** State of a single run, so one pipeline can be run many times, even concurrently. */
export class Run {
  readonly stats: PipelineStats = { extracted: 0, transformed: 0, loaded: 0, failed: 0 };
  readonly ctx: PipelineContext = {
    runId: randomUUID(),
    startedAt: new Date(),
    stats: this.stats,
    meta: {},
  };
  private readonly origins = new Map<unknown, string>();

  constructor(private readonly settings: RunSettings) {}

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

  /** Runs a step's function, with retries, and returns the last error instead of throwing it. */
  async attempt<R>(step: string, options: StepOptions, fn: Attempt<R>): Promise<Outcome<R>> {
    try {
      const value = await runAttempts(fn, options, (err, attempt, waitMs) =>
        this.settings.logger.warn(
          `${step} failed, retry ${attempt} of ${options.retries} in ${waitMs}ms: ${toError(err).message}`,
        ),
      );
      return { ok: true, value };
    } catch (error) {
      return { ok: false, error };
    }
  }

  /** Gives records to `onBadRecord` when there is one. Otherwise throws the error, which ends the run. */
  async giveUp(step: string, records: readonly unknown[], err: unknown): Promise<void> {
    if (!this.settings.onBadRecord) {
      this.blame(err, step);
      throw err;
    }
    await this.reject(this.settings.onBadRecord, records, toError(err), step);
  }

  private async reject(
    handler: BadRecordHandler,
    records: readonly unknown[],
    error: Error,
    step: string,
  ): Promise<void> {
    for (const record of records) {
      try {
        await handler({ record, error, step, ctx: this.ctx });
      } catch (err) {
        // Carrying on would lose the record without a trace.
        this.blame(err, "onBadRecord");
        throw err;
      }
      this.stats.failed++;
    }
    const { maxBadRecords } = this.settings;
    if (this.stats.failed > maxBadRecords) {
      const tooMany = new Error(`More than ${maxBadRecords} bad records. Last error: ${error.message}`);
      this.blame(tooMany, step);
      throw tooMany;
    }
  }
}

export function toError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err));
}
