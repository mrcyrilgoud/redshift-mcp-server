# Redshift MCP server

TypeScript MCP server for inspecting Amazon Redshift (or Postgres-compatible) schemas and running SQL over stdio.

**Tools:** `list_tables`, `describe_table`, `execute_query` (SELECT / WITH / EXPLAIN, paginated), `batch_execute_queries`.
**Resources:** `redshift://{env}/schemas`, `redshift://{env}/{schema}/{table}`.

Configure with `.env` (`REDSHIFT_HOST`, `REDSHIFT_PORT`, `REDSHIFT_DATABASE`, `REDSHIFT_USER`, `REDSHIFT_PASSWORD`) or `redshift.config.json` for multiple environments.

```bash
npm install
npm run build
npm start
```
