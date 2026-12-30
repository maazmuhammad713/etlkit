# Contributing to etlkit

Thanks for helping out. Bug reports, ideas, documentation fixes and code are all welcome.

## Before you start

- **Found a bug or have an idea?** [Open an issue](https://github.com/maazmuhammad713/etlkit/issues/new/choose).
- **Want to write code?** Issues labeled [good first issue](https://github.com/maazmuhammad713/etlkit/labels/good%20first%20issue) or [help wanted](https://github.com/maazmuhammad713/etlkit/labels/help%20wanted) are good places to start. Comment on the issue so nobody else does the same work.
- **Planning a new feature or a breaking change?** Open an issue first, so we can agree on it before you spend time on it. Small fixes can go straight to a pull request.
- **Found a security problem?** Don't open an issue. See [SECURITY.md](SECURITY.md).

## Set up the project

You need Node 22.18 or later. Fork the repository on GitHub, then:

```bash
git clone https://github.com/YOUR-USERNAME/etlkit.git
cd etlkit
npm install
git switch -c my-change
```

| Command | What it does |
| --- | --- |
| `npm test` | Runs the tests |
| `npm test -- --watch` | Runs tests again as you edit |
| `npm run build` | Compiles to `dist` and checks types |
| `npm run example` | Builds, then runs the [CSV to SQLite](examples/csv-to-sqlite) example |
| `npm run example:paginated-api` | Builds, then runs the [Paginated API](examples/paginated-api) example |

## Where things are

| File | What it holds |
| --- | --- |
| `src/pipeline.ts` | The pipeline steps, batching and events |
| `src/run.ts` | The state of one run, and bad record handling |
| `src/retry.ts` | Retries and timeouts |
| `src/types.ts` | Public types |

## Send a pull request

1. Keep it to one change. Smaller pull requests are reviewed faster.
2. Add tests for new behavior. For a bug, add a test that fails without your fix.
3. Update the README if you change how the library is used, and add a line to [CHANGELOG.md](CHANGELOG.md) under an `Unreleased` heading at the top.
4. Run `npm run build` and `npm test`, then open the pull request against `main`.

GitHub Actions tests every pull request on Node 22, 24 and 26. All of them have to pass before it can be merged. If it's your first contribution, a maintainer may need to approve the test run.

You may also meet Pip, a rabbit plumber who dances on your pull request while the tests run. [CodeRabbit](https://www.coderabbit.ai), an AI reviewer, may leave suggestions in Pip's voice too. It can be wrong, so if you disagree with a suggestion, just say why. A maintainer always makes the final decision.

etlkit has no runtime dependencies and aims to stay small, so please open an issue before adding one.

By contributing, you agree that your work is released under the [MIT license](LICENSE), and that you'll follow the [code of conduct](CODE_OF_CONDUCT.md).
