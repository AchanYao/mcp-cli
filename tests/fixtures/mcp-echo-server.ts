/**
 * Minimal stdio MCP server for daemon tests.
 * tools/list returns a description containing the call count so caching is observable.
 */

let listCalls = 0;

function send(message: unknown): void {
  process.stdout.write(`${JSON.stringify(message)}\n`);
}

function handle(message: {
  id?: string | number;
  method?: string;
  params?: Record<string, unknown>;
}): void {
  if (message.id === undefined) return;

  switch (message.method) {
    case 'initialize':
      send({
        jsonrpc: '2.0',
        id: message.id,
        result: {
          protocolVersion: message.params?.protocolVersion ?? '2025-06-18',
          capabilities: { tools: {} },
          serverInfo: { name: 'echo-fixture', version: '1.0.0' },
        },
      });
      return;

    case 'ping':
      send({ jsonrpc: '2.0', id: message.id, result: {} });
      return;

    case 'tools/list':
      listCalls++;
      send({
        jsonrpc: '2.0',
        id: message.id,
        result: {
          tools: [
            {
              name: 'echo',
              description: `list-call-${listCalls}`,
              inputSchema: {
                type: 'object',
                properties: { message: { type: 'string' } },
              },
            },
          ],
        },
      });
      return;

    case 'tools/call': {
      const args = (message.params?.arguments ?? {}) as {
        message?: string;
      };
      send({
        jsonrpc: '2.0',
        id: message.id,
        result: {
          content: [
            {
              type: 'text',
              text: `echo:${args.message ?? ''} (list-calls=${listCalls})`,
            },
          ],
        },
      });
      return;
    }

    default:
      send({
        jsonrpc: '2.0',
        id: message.id,
        error: { code: -32601, message: `Method not found: ${message.method}` },
      });
  }
}

let buffer = '';
process.stdin.on('data', (chunk: Buffer) => {
  buffer += chunk.toString();
  let newline = buffer.indexOf('\n');
  while (newline !== -1) {
    const line = buffer.slice(0, newline).trim();
    buffer = buffer.slice(newline + 1);
    if (line) {
      try {
        handle(JSON.parse(line));
      } catch {
        // Ignore malformed input
      }
    }
    newline = buffer.indexOf('\n');
  }
});

process.stdin.on('end', () => process.exit(0));