# Paginated API

Reads pages of orders from a small local HTTP server, retries temporary failures, and writes the active orders to a JSON file.

From the root of the repository, with Node 22.18 or later:

```bash
npm install
npm run example:paginated-api
```

The server uses Node's built-in `http` module, so the example runs offline with nothing else to install.

## What happens to the data

| Situation | Result |
| --- | --- |
| 11 orders spread across 4 pages | Fetched one page at a time in an async generator |
| `503` on page 2 and two `502` errors on page 4 | Retried with `retry`, then read normally |
| `4xx` client errors (other than `429`) | Not retried, because `shouldRetry` returns `false` |
| Cancelled orders | Filtered out |
| Mixed-case emails and amounts in cents | Normalized to lowercase emails and dollar amounts |

Of the 11 orders returned across 4 pages (7 HTTP requests in total, including 3 retried failures), 2 cancelled orders are skipped and 9 active orders are written in batches to `output/orders.json`:

```json
{"id":"ord_1001","customer":"mina.patel@example.com","status":"paid","total":48.5,"placedAt":"2026-02-01T09:15:00Z"}
```

## The code

- [index.mts](index.mts) is the pipeline and paginated `extract` generator. Start here.
- [server.mts](server.mts) runs the local `/orders` HTTP endpoint and fails in the same places on every run.
