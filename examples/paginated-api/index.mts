import { appendFileSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";
import { Pipeline, retry } from "etlkit";
import { startOrderServer } from "./server.mts";
import type { ApiOrder, OrdersPage } from "./server.mts";

class HttpError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "HttpError";
    this.status = status;
  }
}

async function fetchPage(baseUrl: string, page: number, signal?: AbortSignal): Promise<OrdersPage> {
  const response = await fetch(`${baseUrl}/orders?page=${page}`, { signal });
  if (!response.ok) {
    const body = (await response.json().catch(() => null)) as { error?: string } | null;
    throw new HttpError(response.status, body?.error ?? response.statusText);
  }
  return (await response.json()) as OrdersPage;
}

/** Reads every page from `/orders`, retrying temporary server or network failures. */
async function* fetchOrders(baseUrl: string): AsyncGenerator<ApiOrder> {
  let page: number | null = 1;
  while (page !== null) {
    const currentPage: number = page;
    const data = await retry((signal) => fetchPage(baseUrl, currentPage, signal), {
      retries: 3,
      delayMs: 50,
      timeoutMs: 2_000,
      // Retry network errors, timeouts, rate limits and 5xx responses, not 4xx client mistakes.
      shouldRetry: (err) => !(err instanceof HttpError) || err.status === 429 || err.status >= 500,
    });
    yield* data.orders;
    page = data.nextPage;
  }
}

const output = join(import.meta.dirname, "output");
const ordersFile = join(output, "orders.json");

const server = await startOrderServer();
try {
  mkdirSync(output, { recursive: true });
  writeFileSync(ordersFile, "[\n");
  let wroteOrder = false;

  const pipeline = new Pipeline()
    .extract(() => fetchOrders(server.url))
    .filter((order) => order.status !== "cancelled")
    .transform((order) => ({
      id: order.id,
      customer: order.customer_email.toLowerCase(),
      status: order.status,
      total: order.amount_cents / 100,
      placedAt: order.placed_at,
    }))
    .load(
      (orders) => {
        const lines = orders.map((order) => {
          const prefix = wroteOrder ? ",\n  " : "  ";
          wroteOrder = true;
          return prefix + JSON.stringify(order);
        });
        appendFileSync(ordersFile, lines.join(""));
      },
      { batchSize: 4 },
    );

  const result = await pipeline.run();
  appendFileSync(ordersFile, wroteOrder ? "\n]\n" : "]\n");

  if (result.success) {
    console.table(JSON.parse(readFileSync(ordersFile, "utf8")));
  }
  console.log(
    `${result.stats.loaded} orders loaded across ${server.stats.requests} requests (${server.stats.failures} failed and retried)`,
  );
  console.log(`Saved to ${relative(process.cwd(), ordersFile)}`);

  if (!result.success) process.exitCode = 1;
} finally {
  await server.close();
}
