import readline from 'node:readline';
import {
  createPgPool,
  createRedisClient,
  loadConfig,
} from '@blinkut/shared';
import { diagnoseOpsQuestion } from './ops-copilot';
import {
  OPS_METRICS_REDIS_KEY,
  type RedMetricsSummary,
  TelemetryCollector,
} from './telemetry';

interface JsonRpcRequest {
  jsonrpc: '2.0';
  id?: string | number | null;
  method: string;
  params?: Record<string, unknown>;
}

export interface McpServerDependencies {
  telemetry: TelemetryCollector;
  pool: ReturnType<typeof createPgPool>;
  redis: ReturnType<typeof createRedisClient>;
}

export const MCP_TOOLS = [
  {
    name: 'query_logs',
    description:
      'Query recent structured application logs from the Blinkut Flash Sale telemetry ring buffer / Redis store, filtered by route, minimum HTTP status code, or search text.',
    inputSchema: {
      type: 'object',
      properties: {
        route: { type: 'string', description: 'Optional route substring (e.g. /api/checkout)' },
        status_min: { type: 'number', description: 'Minimum HTTP status code (e.g. 400 or 500)' },
        search: { type: 'string', description: 'Case-insensitive keyword or correlation ID' },
        limit: { type: 'number', description: 'Maximum logs to return (default 20)' },
      },
    },
  },
  {
    name: 'get_red_metrics',
    description:
      'Retrieve Prometheus RED metrics (Rate/RPS, Error rate & counts, Duration p50/p95/p99) and DLQ depth.',
    inputSchema: {
      type: 'object',
      properties: {},
    },
  },
  {
    name: 'diagnose_spike',
    description:
      'Run automated root-cause analysis over logs, RED metrics, and DLQ/outbox state for an operational question.',
    inputSchema: {
      type: 'object',
      required: ['question'],
      properties: {
        question: {
          type: 'string',
          description: 'Natural language ops question (e.g. "Why did checkout errors spike?")',
        },
      },
    },
  },
];

/** Handle a single MCP JSON-RPC 2.0 request and return the JSON-RPC response (or null for notifications). */
export async function handleMcpRequest(
  req: JsonRpcRequest,
  deps: McpServerDependencies,
): Promise<Record<string, unknown> | null> {
  if (req.method === 'notifications/initialized') {
    return null;
  }

  if (req.method === 'initialize') {
    return {
      jsonrpc: '2.0',
      id: req.id ?? null,
      result: {
        protocolVersion: '2024-11-05',
        serverInfo: {
          name: 'blinkut-ops-mcp',
          version: '1.0.0',
        },
        capabilities: {
          tools: {},
        },
      },
    };
  }

  if (req.method === 'tools/list') {
    return {
      jsonrpc: '2.0',
      id: req.id ?? null,
      result: {
        tools: MCP_TOOLS,
      },
    };
  }

  if (req.method === 'tools/call') {
    const params = req.params ?? {};
    const toolName = String(params.name ?? '');
    const args = (params.arguments ?? {}) as Record<string, unknown>;

    if (toolName === 'query_logs') {
      const logs = await deps.telemetry.queryLogs({
        route: typeof args.route === 'string' ? args.route : undefined,
        statusMin: typeof args.status_min === 'number' ? args.status_min : undefined,
        search: typeof args.search === 'string' ? args.search : undefined,
        limit: typeof args.limit === 'number' ? args.limit : 20,
      });
      return {
        jsonrpc: '2.0',
        id: req.id ?? null,
        result: {
          content: [{ type: 'text', text: JSON.stringify({ count: logs.length, logs }, null, 2) }],
        },
      };
    }

    if (toolName === 'get_red_metrics') {
      let summary: RedMetricsSummary | null = null;
      try {
        const cached = await deps.redis.get(OPS_METRICS_REDIS_KEY);
        if (cached) summary = JSON.parse(cached) as RedMetricsSummary;
      } catch {
        // Fallback to local collector
      }
      if (!summary) {
        summary = deps.telemetry.getSummary(0);
      }
      return {
        jsonrpc: '2.0',
        id: req.id ?? null,
        result: {
          content: [{ type: 'text', text: JSON.stringify(summary, null, 2) }],
        },
      };
    }

    if (toolName === 'diagnose_spike') {
      const question =
        typeof args.question === 'string' && args.question.trim().length > 0
          ? args.question
          : 'What errors are currently happening?';
      const diagnosis = await diagnoseOpsQuestion(question, {
        telemetry: deps.telemetry,
        pool: deps.pool,
        redis: deps.redis,
      });
      return {
        jsonrpc: '2.0',
        id: req.id ?? null,
        result: {
          content: [{ type: 'text', text: JSON.stringify(diagnosis, null, 2) }],
        },
      };
    }

    return {
      jsonrpc: '2.0',
      id: req.id ?? null,
      error: {
        code: -32601,
        message: `Unknown tool: ${toolName}`,
      },
    };
  }

  return {
    jsonrpc: '2.0',
    id: req.id ?? null,
    error: {
      code: -32601,
      message: `Method not found: ${req.method}`,
    },
  };
}

/** Run the stdio MCP server loop when invoked as a standalone process. */
async function runStdioMcpServer(): Promise<void> {
  const config = loadConfig();
  const pool = createPgPool(config.databaseUrl, 5);
  const redis = createRedisClient(config.redisUrl);
  const telemetry = new TelemetryCollector(redis);

  const rl = readline.createInterface({
    input: process.stdin,
    crlfDelay: Infinity,
  });

  rl.on('line', async (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    try {
      const req = JSON.parse(trimmed) as JsonRpcRequest;
      const response = await handleMcpRequest(req, { telemetry, pool, redis });
      if (response) {
        process.stdout.write(`${JSON.stringify(response)}\n`);
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      process.stdout.write(
        `${JSON.stringify({
          jsonrpc: '2.0',
          id: null,
          error: { code: -32700, message: `Parse error: ${msg}` },
        })}\n`,
      );
    }
  });

  rl.on('close', async () => {
    await redis.quit();
    await pool.end();
    process.exit(0);
  });
}

if (require.main === module) {
  runStdioMcpServer().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
