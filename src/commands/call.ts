/**
 * Call command - Execute a tool with arguments
 *
 * Output behavior:
 * - Default: Raw text content to stdout (CLI-friendly)
 * - With --json: Full JSON response to stdout
 * - Errors always go to stderr
 */

import { readFile } from 'node:fs/promises';
import {
  type McpConnection,
  debug,
  getConnection,
  getTimeoutMs,
  safeClose,
} from '../client.js';
import {
  type McpServersConfig,
  type ServerConfig,
  getServerConfig,
  loadConfig,
} from '../config.js';
import {
  CliExitError,
  ErrorCode,
  formatCliError,
  invalidJsonArgsError,
  invalidTargetError,
  serverConnectionError,
  toolExecutionError,
  toolNotFoundError,
} from '../errors.js';
import { formatJson, formatToolResult } from '../output.js';
import { writeStdoutLine } from '../stdio.js';

export interface CallOptions {
  target: string; // "server/tool"
  args?: string; // JSON arguments
  configPath?: string;
}

/**
 * Parse target into server and tool name
 */
function parseTarget(target: string): { server: string; tool: string } {
  const slashIndex = target.indexOf('/');
  if (slashIndex === -1) {
    throw new Error(formatCliError(invalidTargetError(target)));
  }
  return {
    server: target.substring(0, slashIndex),
    tool: target.substring(slashIndex + 1),
  };
}

/**
 * Parse JSON arguments from string or stdin
 */
export async function parseArgs(
  argsString?: string,
): Promise<Record<string, unknown>> {
  let jsonString: string;

  if (argsString && argsString !== '-') {
    jsonString = argsString;
  } else if (!process.stdin.isTTY) {
    // Read from stdin with timeout - use timer cleanup to prevent memory leak
    const timeoutMs = getTimeoutMs();
    const chunks: Buffer[] = [];
    let timeoutId: ReturnType<typeof setTimeout> | undefined;

    const readPromise = (async () => {
      for await (const chunk of process.stdin) {
        chunks.push(chunk);
      }
      return Buffer.concat(chunks).toString('utf-8').trim();
    })();

    const timeoutPromise = new Promise<string>((_, reject) => {
      timeoutId = setTimeout(
        () => reject(new Error(`stdin read timed out after ${timeoutMs}ms`)),
        timeoutMs,
      );
    });

    try {
      jsonString = await Promise.race([readPromise, timeoutPromise]);
    } finally {
      if (timeoutId) clearTimeout(timeoutId);
    }
  } else {
    // No arguments provided
    return {};
  }

  if (!jsonString) {
    return {};
  }

  if (jsonString.startsWith('@')) {
    const filePath = jsonString.slice(1);
    if (!filePath) {
      throw new Error(
        formatCliError(
          invalidJsonArgsError(jsonString, 'Missing file path after @'),
        ),
      );
    }
    try {
      jsonString = (await readFile(filePath, 'utf-8')).trim();
    } catch (e) {
      throw new Error(
        formatCliError(
          invalidJsonArgsError(
            jsonString,
            `Unable to read argument file: ${(e as Error).message}`,
          ),
        ),
      );
    }
  }

  try {
    return JSON.parse(jsonString);
  } catch (e) {
    throw new Error(
      formatCliError(invalidJsonArgsError(jsonString, (e as Error).message)),
    );
  }
}

/**
 * Execute the call command
 */
export async function callCommand(options: CallOptions): Promise<void> {
  let config: McpServersConfig;

  try {
    config = await loadConfig(options.configPath);
  } catch (error) {
    throw new CliExitError((error as Error).message, ErrorCode.CLIENT_ERROR);
  }

  let serverName: string;
  let toolName: string;

  try {
    const parsed = parseTarget(options.target);
    serverName = parsed.server;
    toolName = parsed.tool;
  } catch (error) {
    throw new CliExitError((error as Error).message, ErrorCode.CLIENT_ERROR);
  }

  let serverConfig: ServerConfig;
  try {
    serverConfig = getServerConfig(config, serverName);
  } catch (error) {
    throw new CliExitError((error as Error).message, ErrorCode.CLIENT_ERROR);
  }

  let args: Record<string, unknown>;
  try {
    args = await parseArgs(options.args);
  } catch (error) {
    throw new CliExitError((error as Error).message, ErrorCode.CLIENT_ERROR);
  }

  let connection: McpConnection;

  try {
    connection = await getConnection(serverName, serverConfig);
  } catch (error) {
    throw new CliExitError(
      formatCliError(
        serverConnectionError(serverName, (error as Error).message),
      ),
      ErrorCode.NETWORK_ERROR,
    );
  }

  let result: unknown;
  try {
    result = await connection.callTool(toolName, args);
  } catch (error) {
    // Try to get available tools for better error message
    let availableTools: string[] | undefined;
    try {
      const tools = await connection.listTools();
      availableTools = tools.map((t) => t.name);
    } catch {
      // Ignore - we'll show error without tool list
    }

    const errMsg = (error as Error).message;
    // Check if it's a "tool not found" type error
    if (errMsg.includes('not found') || errMsg.includes('unknown tool')) {
      throw new CliExitError(
        formatCliError(toolNotFoundError(toolName, serverName, availableTools)),
        ErrorCode.SERVER_ERROR,
      );
    }
    throw new CliExitError(
      formatCliError(toolExecutionError(toolName, serverName, errMsg)),
      ErrorCode.SERVER_ERROR,
    );
  } finally {
    await safeClose(connection.close);
  }

  // Extract text content from MCP response for CLI-friendly output
  // Uses formatToolResult which extracts text from MCP content array
  await writeStdoutLine(formatToolResult(result));
}
