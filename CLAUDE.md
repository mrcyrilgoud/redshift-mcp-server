# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

- Build: `npm run build` (compiles TypeScript from `src/` to `dist/` via `tsc`)
- Run: `npm start` (executes `dist/index.js`; requires a prior build)
- No test runner is configured (`npm test` is a placeholder that exits 1).

There is no lint or typecheck script — `npm run build` is the only validator. Run it after edits to catch type errors.

## Architecture

This is a single-file MCP (Model Context Protocol) server that exposes a read-only interface to an AWS Redshift cluster over stdio. The entire server lives in [src/index.ts](src/index.ts).

Key design points that are non-obvious from skimming:

- **Transport is stdio**, so anything written to stdout corrupts the MCP protocol stream. All logging must use `console.error`. This is also why `.env` is parsed by hand (lines 10–31) instead of using the `dotenv` package — `dotenv` prints to stdout on load and breaks the transport.
- **Config comes from environment variables only**: `REDSHIFT_HOST`, `REDSHIFT_PORT` (default 5439), `REDSHIFT_DATABASE`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD`. Missing required vars cause `process.exit(1)` at startup. A `redshift.config.json` file exists in the repo root but is **not read by the code** — it appears to be an external multi-environment config consumed by whatever launches the server (e.g., an MCP client config that selects an environment and injects the corresponding env vars).
- **Connection**: uses `pg.Pool` with SSL (`rejectUnauthorized: false`) and a 10s connect timeout. Every `query()` call checks out a client and releases it in `finally`.
- **Read-only safety**: the `execute_query` tool only permits SQL whose trimmed-lowercased prefix is `select`, `with`, or `explain`. This is a string-prefix check, not a SQL parser — keep that in mind when modifying it.
- **Redshift-specific catalog views**: schema/table listing uses `SVV_ALL_SCHEMAS`, `SVV_ALL_TABLES`, and `SVV_COLUMNS` because they unify standard and external (Spectrum) schemas. The schema-list resource falls back to `pg_namespace` if `SVV_ALL_SCHEMAS` is unavailable.

### MCP surface

Resources:
- `redshift://schemas` — list of all schemas
- `redshift://{schema}/{table}` — column info for a table

Tools:
- `list_tables(schema)` — tables in a schema
- `describe_table(schema, table)` — column info (mirrors the table-schema resource; duplicated because some agents only consume tools)
- `execute_query(sql)` — runs SELECT/WITH/EXPLAIN

When adding a new tool or resource, register it on the `server` instance in `src/index.ts` and rebuild; there is no separate routing layer.
