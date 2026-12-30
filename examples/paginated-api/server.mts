import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";

export interface ApiOrder {
  id: string;
  customer_email: string;
  amount_cents: number;
  status: "paid" | "shipped" | "cancelled";
  placed_at: string;
}

export interface OrdersPage {
  page: number;
  orders: ApiOrder[];
  nextPage: number | null;
}

export interface OrderServer {
  url: string;
  stats: { requests: number; failures: number };
  close: () => Promise<void>;
}

const PAGE_SIZE = 3;

const ORDERS: readonly ApiOrder[] = [
  { id: "ord_1001", customer_email: "Mina.Patel@example.com", amount_cents: 4850, status: "paid", placed_at: "2026-02-01T09:15:00Z" },
  { id: "ord_1002", customer_email: "liam.chen@example.com", amount_cents: 12500, status: "shipped", placed_at: "2026-02-01T10:02:00Z" },
  { id: "ord_1003", customer_email: "sofia.rossi@example.com", amount_cents: 3200, status: "cancelled", placed_at: "2026-02-01T10:40:00Z" },
  { id: "ord_1004", customer_email: "Noah.Kim@example.com", amount_cents: 8999, status: "paid", placed_at: "2026-02-01T11:18:00Z" },
  { id: "ord_1005", customer_email: "ava.silva@example.com", amount_cents: 6400, status: "shipped", placed_at: "2026-02-01T12:05:00Z" },
  { id: "ord_1006", customer_email: "lucas.meyer@example.com", amount_cents: 1590, status: "paid", placed_at: "2026-02-01T13:22:00Z" },
  { id: "ord_1007", customer_email: "Emma.Dubois@example.com", amount_cents: 21000, status: "shipped", placed_at: "2026-02-01T14:11:00Z" },
  { id: "ord_1008", customer_email: "oliver.novak@example.com", amount_cents: 5400, status: "cancelled", placed_at: "2026-02-01T15:03:00Z" },
  { id: "ord_1009", customer_email: "chloe.tan@example.com", amount_cents: 7750, status: "paid", placed_at: "2026-02-01T15:49:00Z" },
  { id: "ord_1010", customer_email: "mateo.garcia@example.com", amount_cents: 13450, status: "shipped", placed_at: "2026-02-01T16:30:00Z" },
  { id: "ord_1011", customer_email: "Zara.Khan@example.com", amount_cents: 4200, status: "paid", placed_at: "2026-02-01T17:12:00Z" },
];

/** Starts a local HTTP server that serves `ORDERS` one page at a time, with fixed hiccups. */
export async function startOrderServer(): Promise<OrderServer> {
  const attemptsByPage = new Map<number, number>();
  const stats = { requests: 0, failures: 0 };

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    stats.requests++;
    const url = new URL(req.url ?? "/", "http://127.0.0.1");

    if (req.method !== "GET" || url.pathname !== "/orders") {
      return sendJson(res, 404, { error: "Not found" });
    }

    const pageParam = url.searchParams.get("page") ?? "1";
    const page = Number(pageParam);
    if (!Number.isInteger(page) || page < 1) {
      return sendJson(res, 400, { error: `Invalid page: "${pageParam}"` });
    }

    const attempt = (attemptsByPage.get(page) ?? 0) + 1;
    attemptsByPage.set(page, attempt);

    // Fail the first attempt on page 2 and the first two attempts on page 4,
    // so `retry` is exercised the same way on every run.
    if (page === 2 && attempt === 1) {
      stats.failures++;
      return sendJson(res, 503, { error: "Service temporarily unavailable" });
    }
    if (page === 4 && attempt <= 2) {
      stats.failures++;
      return sendJson(res, 502, { error: "Upstream gateway error" });
    }

    const start = (page - 1) * PAGE_SIZE;
    const orders = ORDERS.slice(start, start + PAGE_SIZE);
    const nextPage = start + PAGE_SIZE < ORDERS.length ? page + 1 : null;
    sendJson(res, 200, { page, orders, nextPage } satisfies OrdersPage);
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.off("error", reject);
      resolve();
    });
  });

  const address = server.address();
  if (!address || typeof address === "string") {
    throw new Error("Expected server to listen on a TCP port");
  }

  return {
    url: `http://127.0.0.1:${address.port}`,
    stats,
    close: () =>
      new Promise<void>((resolve, reject) => {
        server.close((err) => (err ? reject(err) : resolve()));
        server.closeIdleConnections();
      }),
  };
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, { "content-type": "application/json; charset=utf-8" });
  res.end(JSON.stringify(body));
}
