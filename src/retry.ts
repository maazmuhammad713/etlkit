export interface RetryOptions {
  /** Extra attempts after the first one fails. */
  retries?: number;
  /** Wait before the first retry. It doubles for each retry after that. Defaults to 200. */
  delayMs?: number;
  /** Longest wait between attempts. Defaults to 30,000. */
  maxDelayMs?: number;
  /** Longest a single attempt may take. No limit by default. */
  timeoutMs?: number;
  /** Return false for errors that trying again can't fix. By default, every error is retried. */
  shouldRetry?: (error: unknown) => boolean;
}

/**
 * Work that can be attempted more than once. The signal is only given when `timeoutMs`
 * is set, and aborts when the time is up.
 */
export type Attempt<R> = (signal?: AbortSignal) => R | Promise<R>;

export class TimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Timed out after ${timeoutMs}ms`);
    this.name = "TimeoutError";
  }
}

const DEFAULT_DELAY_MS = 200;
const DEFAULT_MAX_DELAY_MS = 30_000;
// Timers with a longer delay than this fire immediately.
const LONGEST_TIMER_MS = 2 ** 31 - 1;

/** Runs `fn` until it succeeds, up to 3 retries by default. Rejects with the last error. */
export async function retry<R>(fn: Attempt<R>, options: RetryOptions = {}): Promise<R> {
  const withDefault = { ...options, retries: options.retries ?? 3 };
  checkRetryOptions(withDefault);
  return runAttempts(fn, withDefault);
}

/** Like `retry`, but does not retry unless told to, and expects checked options. */
export async function runAttempts<R>(
  fn: Attempt<R>,
  options: RetryOptions,
  onRetry?: (error: unknown, attempt: number, waitMs: number) => void,
): Promise<R> {
  const retries = options.retries ?? 0;
  for (let attempt = 1; ; attempt++) {
    try {
      return await (options.timeoutMs === undefined ? fn() : withTimeout(fn, options.timeoutMs));
    } catch (err) {
      if (attempt > retries || options.shouldRetry?.(err) === false) throw err;
      const waitMs = backoffDelay(attempt, options);
      onRetry?.(err, attempt, waitMs);
      await new Promise((resolve) => setTimeout(resolve, waitMs));
    }
  }
}

/** Half of the wait is random, so many clients don't all retry at the same moment. */
export function backoffDelay(attempt: number, options: RetryOptions, random = Math.random()): number {
  const { delayMs = DEFAULT_DELAY_MS, maxDelayMs = DEFAULT_MAX_DELAY_MS } = options;
  const longest = Math.min(delayMs * 2 ** (attempt - 1), maxDelayMs);
  return Math.round(longest * (0.5 + random / 2));
}

export function checkRetryOptions(options: RetryOptions): void {
  const { retries, timeoutMs } = options;
  if (retries !== undefined && !(Number.isSafeInteger(retries) && retries >= 0)) {
    throw new RangeError(`retries must be 0 or a positive whole number, got ${retries}.`);
  }
  if (timeoutMs !== undefined && !(timeoutMs >= 1 && timeoutMs <= LONGEST_TIMER_MS)) {
    throw new RangeError(`timeoutMs must be between 1 and ${LONGEST_TIMER_MS}, got ${timeoutMs}.`);
  }
  for (const name of ["delayMs", "maxDelayMs"] as const) {
    const value = options[name];
    if (value !== undefined && !(value >= 0 && value <= LONGEST_TIMER_MS)) {
      throw new RangeError(`${name} must be between 0 and ${LONGEST_TIMER_MS}, got ${value}.`);
    }
  }
}

async function withTimeout<R>(fn: Attempt<R>, timeoutMs: number): Promise<R> {
  const controller = new AbortController();
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      const error = new TimeoutError(timeoutMs);
      // Reject first, so the caller sees the timeout and not the error the abort causes.
      reject(error);
      controller.abort(error);
    }, timeoutMs);
  });
  try {
    return await Promise.race([timeout, fn(controller.signal)]);
  } finally {
    clearTimeout(timer);
  }
}
