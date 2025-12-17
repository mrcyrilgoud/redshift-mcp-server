#!/usr/bin/env node
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import pg from "pg";
import fs from "fs";
import path from "path";
import { z } from "zod";

// Manually load .env to avoid 'dotenv' package printing to stdout/stderr which breaks MCP
try {
    // Check root dir
    const envPath = path.resolve(process.cwd(), ".env");
    if (fs.existsSync(envPath)) {
        const envConfig = fs.readFileSync(envPath, "utf8");
        for (const line of envConfig.split("\n")) {
            const match = line.match(/^\s*([\w.-]+)\s*=\s*(.*)?\s*$/);
            if (match) {
                const key = match[1];
                let value = match[2] || "";
                if (value.startsWith('"') && value.endsWith('"')) {
                    value = value.slice(1, -1);
                }
                if (!process.env[key]) {
                    process.env[key] = value;
                }
            }
        }
    }
} catch (error) {
    console.error("Error loading .env file", error);
}

const server = new McpServer({
    name: "aws-redshift",
    version: "1.0.0",
});

const config = {
    host: process.env.REDSHIFT_HOST,
    port: parseInt(process.env.REDSHIFT_PORT || "5439"),
    database: process.env.REDSHIFT_DATABASE,
    user: process.env.REDSHIFT_USER,
    password: process.env.REDSHIFT_PASSWORD,
    ssl: { rejectUnauthorized: false },
    keepAlive: true,
    connectionTimeoutMillis: 10000, // 10s timeout
};

if (!config.host || !config.database || !config.user || !config.password) {
    console.error("Error: Missing required environment variables (REDSHIFT_HOST, REDSHIFT_DATABASE, REDSHIFT_USER, REDSHIFT_PASSWORD)");
    process.exit(1);
}

const pool = new pg.Pool(config);

// Helper to run queries safely
async function query(sql: string, params: any[] = []) {
    const client = await pool.connect();
    try {
        return await client.query(sql, params);
    } finally {
        client.release();
    }
}

// Simple in-memory cache
const CACHE_TTL = 5 * 60 * 1000; // 5 minutes

interface CacheEntry {
    timestamp: number;
    data: any;
}

const schemaCache: CacheEntry = { timestamp: 0, data: null };
const tableCache = new Map<string, CacheEntry>();

function getCached<T>(entry: CacheEntry | undefined): T | null {
    if (!entry || !entry.data) return null;
    if (Date.now() - entry.timestamp > CACHE_TTL) return null;
    return entry.data;
}

function setCached(entry: CacheEntry, data: any) {
    entry.timestamp = Date.now();
    entry.data = data;
}

// Resources

// List Schemas (including external)
// We use a resource to expose the schema catalog
server.resource(
    "schema-list",
    "redshift://schemas",
    async (uri) => {
        const cached = getCached<any[]>(schemaCache);
        if (cached) {
            return {
                contents: [{
                    uri: uri.href,
                    text: JSON.stringify(cached, null, 2),
                }],
            };
        }

        // Query SVV_ALL_SCHEMAS or SVV_EXTERNAL_SCHEMAS + standard
        // SVV_ALL_SCHEMAS is a union of all schemas.
        const sql = `
      SELECT schema_name, schema_owner, schema_type
      FROM svv_all_schemas
      ORDER BY schema_name
    `;

        try {
            const result = await query(sql);
            setCached(schemaCache, result.rows);
            return {
                contents: [{
                    uri: uri.href,
                    text: JSON.stringify(result.rows, null, 2),
                }],
            };
        } catch (error: any) {
            // Fallback if SVV is not accessible (though it should be on Redshift)
            const fallbackSql = "SELECT nspname as schema_name FROM pg_namespace ORDER BY nspname";
            try {
                const result = await query(fallbackSql);
                return {
                    contents: [{
                        uri: uri.href,
                        text: JSON.stringify(result.rows, null, 2),
                    }],
                };
            } catch (fbError: any) {
                throw new Error(`Failed to list schemas: ${error.message} (Fallback failed: ${fbError.message})`);
            }
        }
    }
);

// Get Table Schema
// redshift://{schema}/{table}
server.resource(
    "table-schema",
    "redshift://{schema}/{table}",
    async (uri, unknownParams) => {
        const variables = unknownParams as any;
        const { schema, table } = variables;
        // Use SVV_COLUMNS to get info including external tables
        const sql = `
      SELECT *
      FROM svv_columns
      WHERE table_schema = $1 AND table_name = $2
      ORDER BY ordinal_position
    `;

        try {
            const result = await query(sql, [schema, table]);
            if (result.rows.length === 0) {
                throw new Error(`Table ${schema}.${table} not found.`);
            }
            return {
                contents: [{
                    uri: uri.href,
                    text: JSON.stringify(result.rows, null, 2),
                }],
            };
        } catch (error: any) {
            throw new Error(`Failed to describe table ${schema}.${table}: ${error.message}`);
        }
    }
);


// Tools

server.tool(
    "list_tables",
    "List all tables in a specific schema (supports external schemas)",
    {
        schema: z.string().describe("The schema name to list tables from"),
    },
    async ({ schema }) => {
        const cacheKey = schema;
        const cachedEntry = tableCache.get(cacheKey);
        const cached = getCached<any[]>(cachedEntry);

        if (cached) {
            return {
                content: [{
                    type: "text",
                    text: JSON.stringify(cached, null, 2),
                }],
            };
        }

        // SVV_ALL_TABLES includes everything
        const sql = `
      SELECT table_name, table_type
      FROM svv_all_tables
      WHERE schema_name = $1
      ORDER BY table_name
    `;

        try {
            const result = await query(sql, [schema]);
            tableCache.set(cacheKey, { timestamp: Date.now(), data: result.rows });
            return {
                content: [{
                    type: "text",
                    text: JSON.stringify(result.rows, null, 2),
                }],
            };
        } catch (error: any) {
            return {
                content: [{ type: "text", text: `Error listing tables: ${error.message}` }],
                isError: true,
            }
        }
    }
);

server.tool(
    "execute_query",
    "Execute a read-only SQL query on Redshift",
    {
        sql: z.string().describe("The SQL query to execute. MUST be a SELECT statement."),
        limit: z.number().optional().default(100).describe("Max number of rows to return (default: 100)"),
        offset: z.number().optional().default(0).describe("Number of rows to skip (default: 0)"),
    },
    async ({ sql, limit, offset }) => {
        const trimmedSql = sql.trim().toLowerCase();
        if (!trimmedSql.startsWith("select") && !trimmedSql.startsWith("with") && !trimmedSql.startsWith("explain")) {
            return {
                content: [{ type: "text", text: "Error: Only SELECT/WITH/EXPLAIN queries are allowed for safety." }],
                isError: true,
            };
        }

        try {
            // Remove trailing semicolon if present to allow wrapping
            let cleanSql = sql.trim();
            if (cleanSql.endsWith(';')) cleanSql = cleanSql.slice(0, -1);

            const paginatedSql = `SELECT * FROM (${cleanSql}) AS query_alias LIMIT $1 OFFSET $2`;
            const result = await query(paginatedSql, [limit, offset]);

            return {
                content: [{
                    type: "text",
                    text: JSON.stringify(result.rows, null, 2),
                }],
            };
        } catch (error: any) {
            return {
                content: [{ type: "text", text: `Error executing query: ${error.message}` }],
                isError: true,
            };
        }
    }
);

server.tool(
    "batch_execute_queries",
    "Execute multiple SQL queries in a sequential transaction. If any query fails, the entire batch is rolled back.",
    {
        queries: z.array(z.string()).describe("Array of SQL queries to execute"),
    },
    async ({ queries }) => {
        const client = await pool.connect();
        const results = [];

        try {
            await client.query("BEGIN");

            for (const sql of queries) {
                // Safety check: simplistic check for obvious non-read/write intent if desired,
                // but usually batch implies desire for write operations (INSERT/UPDATE).
                // Allowing standard operations.

                const result = await client.query(sql);
                results.push({
                    query: sql,
                    status: "success",
                    rowCount: result.rowCount,
                    rows: result.rows
                });
            }

            await client.query("COMMIT");

            return {
                content: [{
                    type: "text",
                    text: JSON.stringify(results, null, 2),
                }],
            };
        } catch (error: any) {
            await client.query("ROLLBACK");
            return {
                content: [{
                    type: "text",
                    text: `Batch transaction failed and rolled back. Error: ${error.message}`
                }],
                isError: true,
            };
        } finally {
            client.release();
        }
    }
);

// Describe table tool (redundant with resource but often useful as a tool for agents)
server.tool(
    "describe_table",
    "Get detailed column information for a table",
    {
        schema: z.string().describe("Schema name"),
        table: z.string().describe("Table name"),
    },
    async ({ schema, table }) => {
        const sql = `
      SELECT *
      FROM svv_columns
      WHERE table_schema = $1 AND table_name = $2
      ORDER BY ordinal_position
    `;

        try {
            const result = await query(sql, [schema, table]);
            if (result.rows.length === 0) {
                return {
                    content: [{ type: "text", text: `Table ${schema}.${table} not found.` }],
                    isError: true,
                };
            }
            return {
                content: [{
                    type: "text",
                    text: JSON.stringify(result.rows, null, 2),
                }],
            };
        } catch (error: any) {
            return {
                content: [{ type: "text", text: `Error describing table: ${error.message}` }],
                isError: true,
            };
        }
    }
);

async function main() {
    const transport = new StdioServerTransport();
    await server.connect(transport);
    console.error("Redshift MCP Server running on stdio");
}

main().catch((error) => {
    console.error("Fatal error:", error);
    process.exit(1);
});
