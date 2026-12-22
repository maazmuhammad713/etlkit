import { retry, TimeoutError } from "./index";
import { backoffDelay } from "./retry";

/** Fails the given number of times, then returns "ok". */
function failing(times: number) {
  let calls = 0;
  return jest.fn(async () => {
    if (++calls <= times) throw new Error(`failure ${calls}`);
    return "ok";
  });
}
const never = () => new Promise<never>(() => {});

describe("retry", () => {
  it("returns the first success", async () => {
    const fn = failing(2);
    await expect(retry(fn, { delayMs: 0 })).resolves.toBe("ok");
    expect(fn).toHaveBeenCalledTimes(3);
  });

  it("gives up after 3 retries by default, with the last error", async () => {
    const fn = failing(10);
    await expect(retry(fn, { delayMs: 0 })).rejects.toThrow("failure 4");
    expect(fn).toHaveBeenCalledTimes(4);
  });

  it("stops when shouldRetry returns false", async () => {
    const fn = failing(10);
    const shouldRetry = (err: unknown) => (err as Error).message !== "failure 2";
    await expect(retry(fn, { delayMs: 0, shouldRetry })).rejects.toThrow("failure 2");
    expect(fn).toHaveBeenCalledTimes(2);
  });

  it("times out each attempt and aborts its signal", async () => {
    const signals: AbortSignal[] = [];
    const attempt = retry((signal) => { signals.push(signal!); return never(); }, {
      retries: 1, delayMs: 0, timeoutMs: 5,
    });

    await expect(attempt).rejects.toEqual(new TimeoutError(5));
    expect(signals).toHaveLength(2);
    expect(signals.every((s) => s.aborted)).toBe(true);
  });

  it("reports the timeout even when aborting makes the work fail", async () => {
    const attempt = retry(
      (signal) => new Promise((_resolve, reject) => {
        signal!.addEventListener("abort", () => reject(new Error("aborted")));
      }),
      { retries: 0, timeoutMs: 5 },
    );
    await expect(attempt).rejects.toBeInstanceOf(TimeoutError);
  });

  it("does not abort work that finishes in time", async () => {
    let signal: AbortSignal | undefined;
    await retry((s) => { signal = s; }, { timeoutMs: 5 });
    await new Promise((resolve) => setTimeout(resolve, 15));
    expect(signal?.aborted).toBe(false);
  });

  it.each([
    { retries: -1 }, { retries: 1.5 }, { retries: Infinity },
    { timeoutMs: 0 }, { timeoutMs: NaN }, { timeoutMs: 2 ** 31 },
    { delayMs: -1 }, { maxDelayMs: Infinity },
  ])("rejects invalid options: %p", async (options) => {
    const fn = failing(0);
    await expect(retry(fn, options)).rejects.toThrow(RangeError);
    expect(fn).not.toHaveBeenCalled();
  });
});

describe("backoffDelay", () => {
  it("doubles up to the maximum", () => {
    const options = { delayMs: 100, maxDelayMs: 500 };
    expect([1, 2, 3, 4, 50].map((n) => backoffDelay(n, options, 1))).toEqual([100, 200, 400, 500, 500]);
  });

  it("randomizes the second half of the wait", () => {
    expect(backoffDelay(1, { delayMs: 100 }, 0)).toBe(50);
    expect(backoffDelay(1, {}, 1)).toBe(200);
  });
});
