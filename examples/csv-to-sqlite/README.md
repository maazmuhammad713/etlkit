# CSV to SQLite

Loads [customers.csv](customers.csv), a small file with the kinds of problems real exports have, into a SQLite database.

From the root of the repository, with Node 22.18 or later:

```bash
npm install
npm run example
```

SQLite is built into Node, so there is nothing else to install. Some Node versions print a warning that it's experimental.

## What happens to the data

| Problem in the file | Result |
| --- | --- |
| Extra spaces, mixed-case emails, lowercase countries | Cleaned |
| `2026-01-14` and `14/01/2026` dates | Both stored as `2026-01-14` |
| `"$1,250.00"` | Stored as the number 1250 |
| Commas, quotes and line breaks inside a field | Read correctly |
| The same email twice | First one kept |
| Missing or invalid email, impossible date, amount that isn't in dollars, missing column | Row rejected |

Of the 16 customers in the file, 8 are loaded, 6 are rejected and 2 are duplicates. The results are in the `output` folder:

- `customers.db` has the clean customers.
- `rejected.jsonl` has the rejected rows, with the line number and reason for each:

```json
{"reason":"Email is missing","record":{"line":5,"fields":["4","Sofia Rossi","","IT","2026-01-15","45.00"]}}
```

You can run it again safely, because loading a customer that's already there replaces it.

## The code

- [index.mts](index.mts) is the pipeline. Start here.
- [clean.mts](clean.mts) checks and cleans one row.
- [csv.mts](csv.mts) reads CSV text as it streams in, so the file can be larger than memory. The duplicate check does remember every email it has seen.
