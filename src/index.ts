#!/usr/bin/env node
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import pg from "pg";
import fs from "fs";
import path from "path";
import { z } from "zod";

// --- Configuration & Connection Management ---

interface RedshiftConfig {
    host: string;
    port: number;
    database: string;
    user: string;
    password?: string;
    ssl?: { rejectUnauthorized: boolean };
    keepAlive?: boolean;
    connectionTimeoutMillis?: number;
}

interface MultiEnvConfig {
    environments: Record<string, RedshiftConfig>;
    default: string;
}

class ConnectionManager {
    private pools: Map<string, pg.Pool> = new Map();
    private configs: Map<string, RedshiftConfig> = new Map();
    private defaultEnv: string = "default";

    constructor() {
        this.loadConfig();
    }

    private loadConfig() {
        // 1. Try to load from REDSHIFT_CONFIG env var (Highest priority for explicit overrides)
        if (process.env.REDSHIFT_CONFIG) {
            try {
                const jsonConfig = JSON.parse(process.env.REDSHIFT_CONFIG) as MultiEnvConfig;
                if (jsonConfig.environments) {
                    for (const [name, config] of Object.entries(jsonConfig.environments)) {
                        this.configs.set(name, this.normalizeConfig(config));
                    }
                }
                if (jsonConfig.default) {
                    this.defaultEnv = jsonConfig.default;
                }
                console.error("Loaded configuration from REDSHIFT_CONFIG environment variable");
            } catch (error) {
                console.error("Error parsing REDSHIFT_CONFIG environment variable", error);
            }
        }

        // 2. Try to load from redshift.config.json
        // We check process.cwd() first, then fallback to relative to the script location (e.g., ../redshift.config.json)
        try {
            const configPath = path.resolve(process.cwd(), "redshift.config.json");
            let loaded = false;

            if (fs.existsSync(configPath)) {
                this.loadConfigFile(configPath);
                loaded = true;
            } else {
                // Fallback: Check relative to script (dist/index.js -> .. -> redshift.config.json)
                // In CJS, __dirname is available.
                try {
                    const relativePath = path.resolve(__dirname, "..", "redshift.config.json");
                    if (fs.existsSync(relativePath)) {
                        this.loadConfigFile(relativePath);
                        loaded = true;
                    }
                } catch (e) {
                    console.error("Error determining script path for config fallback:", e);
                }
            }

            if (!loaded) {
                console.error("redshift.config.json not found in CWD or project root.");
            }

        } catch (error) {
            console.error("Error loading redshift.config.json", error);
        }

        // 3. Load from .env (as "default" or override if specific env vars exist)
        // Manually load .env to avoid 'dotenv' side effects
        this.loadEnvFile();

        const envConfig = {
            host: process.env.REDSHIFT_HOST,
            port: process.env.REDSHIFT_PORT ? parseInt(process.env.REDSHIFT_PORT) : undefined,
            database: process.env.REDSHIFT_DATABASE,
            user: process.env.REDSHIFT_USER,
            password: process.env.REDSHIFT_PASSWORD,
        };

        if (envConfig.host && envConfig.database && envConfig.user) {
            // If .env config exists, it becomes the "default" if no other default was set 
            // OR it overrides the "default" entry if one existed but was incomplete.

            const defaultConfig: RedshiftConfig = {
                host: envConfig.host,
                port: envConfig.port || 5439,
                database: envConfig.database,
                user: envConfig.user,
                password: envConfig.password || "",
                ssl: { rejectUnauthorized: false },
                keepAlive: true,
                connectionTimeoutMillis: 10000
            };

            // If we didn't have a default from JSON, or if we want .env to take precedence for 'default' key:
            this.configs.set("default", defaultConfig);
        }
    }

    private loadConfigFile(filePath: string) {
        try {
            const fileContent = fs.readFileSync(filePath, "utf8");
            const jsonConfig = JSON.parse(fileContent) as MultiEnvConfig;

            if (jsonConfig.environments) {
                for (const [name, config] of Object.entries(jsonConfig.environments)) {
                    // Only set if not already set by env var
                    if (!this.configs.has(name)) {
                        this.configs.set(name, this.normalizeConfig(config));
                    }
                }
            }
            if (jsonConfig.default && !this.defaultEnv) {
                this.defaultEnv = jsonConfig.default;
            }
            console.error(`Loaded configuration from ${filePath}`);
        } catch (error) {
            console.error(`Error parsing config file ${filePath}`, error);
        }
    }

    private loadEnvFile() {
        try {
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
    }

    private normalizeConfig(config: any): RedshiftConfig {
        return {
            host: config.host,
            port: parseInt(config.port || "5439"),
            database: config.database,
            user: config.user,
            password: config.password,
            ssl: config.ssl || { rejectUnauthorized: false },
            keepAlive: config.keepAlive !== false,
            connectionTimeoutMillis: config.connectionTimeoutMillis || 10000,
        };
    }

    public getPool(envName?: string): pg.Pool {
        const targetEnv = envName || this.defaultEnv;

        if (this.pools.has(targetEnv)) {
            return this.pools.get(targetEnv)!;
        }

        const config = this.configs.get(targetEnv);
        if (!config) {
            // Fallback: If user asks for 'default' but it wasn't explicitly set, 
            // check if we have ANY configs. If so, list them in error.
            const available = Array.from(this.configs.keys()).join(", ");
            throw new Error(`Environment '${targetEnv}' not configured. Available: ${available || "none"}`);
        }

        const pool = new pg.Pool(config);
        this.pools.set(targetEnv, pool);
        return pool;
    }

    public getAvailableEnvironments(): string[] {
        return Array.from(this.configs.keys());
    }

    public getDefaultEnv(): string {
        return this.defaultEnv;
    }
}

const connectionManager = new ConnectionManager();

// Helper to run queries safely
async function query(sql: string, params: any[] = [], env?: string) {
    const pool = connectionManager.getPool(env);
    const client = await pool.connect();
    try {
        return await client.query(sql, params);
    } finally {
        client.release();
    }
}

// --- Server Setup ---

const server = new McpServer({
    name: "aws-redshift",
    version: "1.0.0",
});

// --- Caching ---

const CACHE_TTL = 5 * 60 * 1000; // 5 minutes

interface CacheEntry {
    timestamp: number;
    data: any;
}

// Map<Environment, Map<Key, Entry>>
const schemaCache = new Map<string, CacheEntry>();
const tableCache = new Map<string, Map<string, CacheEntry>>();

function getCached<T>(entry: CacheEntry | undefined): T | null {
    if (!entry || !entry.data) return null;
    if (Date.now() - entry.timestamp > CACHE_TTL) return null;
    return entry.data;
}

function setCached(entry: CacheEntry, data: any) {
    entry.timestamp = Date.now();
    entry.data = data;
}

// Helper for env-aware cache keys
function getSchemaCache(env: string): CacheEntry {
    if (!schemaCache.has(env)) {
        schemaCache.set(env, { timestamp: 0, data: null });
    }
    return schemaCache.get(env)!;
}

function getTableCache(env: string, key: string): CacheEntry | undefined {
    if (!tableCache.has(env)) tableCache.set(env, new Map());
    return tableCache.get(env)!.get(key);
}

function setTableCache(env: string, key: string, data: any) {
    if (!tableCache.has(env)) tableCache.set(env, new Map());
    const entry = { timestamp: Date.now(), data };
    tableCache.get(env)!.set(key, entry);
}


// --- Resources ---

// List Schemas
// URI: redshift://{env}/schemas  OR redshift:///schemas (uses default)
server.resource(
    "schema-list",
    "redshift://{env}/schemas",
    async (uri, params) => {
        // pattern matching might return empty string for env if it's "redshift:///schemas" ? 
        // The SDK might match {env} as empty string if strictly following pattern.
        // Actually, for optional params in URI templates, it's tricky.
        // Let's rely on the SDK's matching. If the pattern is "redshift://{env}/schemas", 
        // a URI like "redshift://dev/schemas" maps env="dev".
        // A URI like "redshift:///schemas" might map env="" or fail depending on SDK implementation.
        // Let's assume explicit env or we need multiple patterns if SDK supports it.
        // For now, let's register a general handler if possible or two patterns.
        // The SDK doesn't support multiple patterns per resource easily without regex.
        // Let's use a single pattern and handle the variable.

        const env = (params as any).env || connectionManager.getDefaultEnv();

        const cached = getCached<any[]>(getSchemaCache(env));
        if (cached) {
            return {
                contents: [{
                    uri: uri.href,
                    text: JSON.stringify(cached, null, 2),
                }],
            };
        }

        const sql = `
      SELECT schema_name, schema_owner, schema_type
      FROM svv_all_schemas
      ORDER BY schema_name
    `;

        try {
            const result = await query(sql, [], env);
            setCached(getSchemaCache(env), result.rows);
            return {
                contents: [{
                    uri: uri.href,
                    text: JSON.stringify(result.rows, null, 2),
                }],
            };
        } catch (error: any) {
            const fallbackSql = "SELECT nspname as schema_name FROM pg_namespace ORDER BY nspname";
            try {
                const result = await query(fallbackSql, [], env);
                return {
                    contents: [{
                        uri: uri.href,
                        text: JSON.stringify(result.rows, null, 2),
                    }],
                };
            } catch (fbError: any) {
                throw new Error(`Failed to list schemas in env '${env}': ${error.message}`);
            }
        }
    }
);

// Get Table Schema
// redshift://{env}/{schema}/{table}
server.resource(
    "table-schema",
    "redshift://{env}/{schema}/{table}",
    async (uri, params) => {
        const { env, schema, table } = params as any;
        const targetEnv = env || connectionManager.getDefaultEnv();

        const sql = `
      SELECT *
      FROM svv_columns
      WHERE table_schema = $1 AND table_name = $2
      ORDER BY ordinal_position
    `;

        try {
            const result = await query(sql, [schema, table], targetEnv);
            if (result.rows.length === 0) {
                throw new Error(`Table ${schema}.${table} not found in env '${targetEnv}'.`);
            }
            return {
                contents: [{
                    uri: uri.href,
                    text: JSON.stringify(result.rows, null, 2),
                }],
            };
        } catch (error: any) {
            throw new Error(`Failed to describe table ${schema}.${table} in env '${targetEnv}': ${error.message}`);
        }
    }
);


// --- Tools ---

server.tool(
    "list_tables",
    "List all tables in a specific schema",
    {
        schema: z.string().describe("The schema name"),
        environment: z.string().optional().describe("The environment to use (e.g., 'dev', 'prod'). Defaults to 'default'."),
    },
    async ({ schema, environment }) => {
        const env = environment || connectionManager.getDefaultEnv();
        const cacheKey = `${env}:${schema}`;
        const cachedEntry = getTableCache(env, schema);
        const cached = getCached<any[]>(cachedEntry);

        if (cached) {
            return {
                content: [{
                    type: "text",
                    text: JSON.stringify(cached, null, 2),
                }],
            };
        }

        const sql = `
      SELECT table_name, table_type
      FROM svv_all_tables
      WHERE schema_name = $1
      ORDER BY table_name
    `;

        try {
            const result = await query(sql, [schema], env);
            setTableCache(env, schema, result.rows);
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
    "Execute a read-only SQL query on Redshift. Can target one or multiple environments.",
    {
        sql: z.string().describe("The SQL query to execute. MUST be a SELECT statement."),
        limit: z.number().optional().default(100).describe("Max rows (default: 100)"),
        offset: z.number().optional().default(0).describe("Offset (default: 0)"),
        environment: z.union([z.string(), z.array(z.string())]).optional().describe("Target environment(s). Pass a string for single env, or array for multiple."),
        raw: z.boolean().optional().default(false).describe("Execute query raw, without pagination wrapper. (default: false)"),
    },
    async ({ sql, limit, offset, environment, raw }) => {
        const trimmedSql = sql.trim().toLowerCase();
        // Allow select/with/explain. If raw is true, user might want to run other things, 
        // but let's stick to read-only semantics for safety unless we want to open it up.
        // For now, keep the safety check.
        if (!trimmedSql.startsWith("select") && !trimmedSql.startsWith("with") && !trimmedSql.startsWith("explain")) {
            return {
                content: [{ type: "text", text: "Error: Only SELECT/WITH/EXPLAIN queries are allowed." }],
                isError: true,
            };
        }

        // Helper to run for one env
        const runForEnv = async (env: string) => {
            try {
                if (raw) {
                    const result = await query(sql, [], env);
                    return { status: "success", rows: result.rows };
                }

                let cleanSql = sql.trim();
                if (cleanSql.endsWith(';')) cleanSql = cleanSql.slice(0, -1);
                const paginatedSql = `SELECT * FROM (${cleanSql}) AS query_alias LIMIT $1 OFFSET $2`;
                const result = await query(paginatedSql, [limit, offset], env);
                return { status: "success", rows: result.rows };
            } catch (error: any) {
                return { status: "error", error: error.message };
            }
        };

        // Case 1: Multiple environments
        if (Array.isArray(environment)) {
            const results: Record<string, any> = {};
            const promises = environment.map(async (env) => {
                results[env] = await runForEnv(env);
            });
            await Promise.all(promises);

            return {
                content: [{
                    type: "text",
                    text: JSON.stringify(results, null, 2),
                }],
            };
        }

        // Case 2: Single environment (string or undefined)
        // If undefined, it falls back to default inside query() -> ConnectionManager
        try {
            const result = await runForEnv(environment || connectionManager.getDefaultEnv());
            if (result.status === "error") throw new Error(result.error);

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
    "Execute multiple SQL queries in a transaction",
    {
        queries: z.array(z.string()).describe("SQL queries to execute"),
        environment: z.string().optional().describe("Target environment"),
        transaction: z.boolean().optional().default(true).describe("Run in a transaction (default: true). Ignored if parallel=true."),
        parallel: z.boolean().optional().default(false).describe("Run queries in parallel (default: false). Implies transaction=false."),
    },
    async ({ queries, environment, transaction = true, parallel = false }) => {
        const pool = connectionManager.getPool(environment);

        if (parallel) {
            try {
                const promises = queries.map(sql => pool.query(sql).then(result => ({
                    query: sql,
                    status: "success",
                    rowCount: result.rowCount,
                    rows: result.rows
                })).catch(error => ({
                    query: sql,
                    status: "error",
                    error: error.message
                })));

                const results = await Promise.all(promises);
                return { content: [{ type: "text", text: JSON.stringify(results, null, 2) }] };
            } catch (error: any) {
                // Should not happen with Promise.all and catch inside map, but just in case
                return {
                    content: [{ type: "text", text: `Parallel batch failed: ${error.message}` }],
                    isError: true,
                };
            }
        }

        // Sequential (Transaction or Non-Transaction)
        const client = await pool.connect();
        const results = [];

        try {
            if (transaction) await client.query("BEGIN");

            for (const sql of queries) {
                try {
                    const result = await client.query(sql);
                    results.push({
                        query: sql,
                        status: "success",
                        rowCount: result.rowCount,
                        rows: result.rows
                    });
                } catch (queryError: any) {
                    if (transaction) throw queryError; // Fail transaction
                    results.push({
                        query: sql,
                        status: "error",
                        error: queryError.message
                    });
                }
            }
            if (transaction) await client.query("COMMIT");
            return { content: [{ type: "text", text: JSON.stringify(results, null, 2) }] };
        } catch (error: any) {
            if (transaction) await client.query("ROLLBACK");
            return {
                content: [{ type: "text", text: `Batch failed: ${error.message}` }],
                isError: true,
            };
        } finally {
            client.release();
        }
    }
);

server.tool(
    "describe_table",
    "Get detailed column information",
    {
        schema: z.string().describe("Schema name"),
        table: z.string().describe("Table name"),
        environment: z.string().optional().describe("Target environment"),
    },
    async ({ schema, table, environment }) => {
        const sql = `
      SELECT *
      FROM svv_columns
      WHERE table_schema = $1 AND table_name = $2
      ORDER BY ordinal_position
    `;

        try {
            const result = await query(sql, [schema, table], environment);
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

// --- Main ---

async function main() {
    const transport = new StdioServerTransport();
    await server.connect(transport);
    console.error("Redshift MCP Server running on stdio");
}

main().catch((error) => {
    console.error("Fatal error:", error);
    process.exit(1);
});
