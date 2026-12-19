/**
 * MCP-CLI Daemon Client - IPC client for communicating with daemon workers
 *
 * Handles spawning daemons, detecting stale connections, and forwarding requests.
 */

import {
  accessSync,
  existsSync,
  mkdirSync,
  readFileSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import {
  type ServerConfig,
  debug,
  getConfigHash,
  getDaemonRequestTimeoutMs,
  getSocketDir,
  getSocketPath,
} from './config.js';
import {
  type DaemonRequest,
  type DaemonResponse,
  isProcessRunning,
  killProcess,
  readPidFile,
  removePidFile,
  removeSocketFile,
} from './daemon.js';

// ============================================================================
// Daemon Connection
// ============================================================================

/**
 * Represents a daemon connection for a specific server
 */
export interface DaemonConnection {
  serverName: string;
  listTools: () => Promise<unknown>;
  callTool: (
    toolName: string,
    args: Record<string, unknown>,
  ) => Promise<unknown>;
  getInstructions: () => Promise<string | undefined>;
  close: () => Promise<void>;
}

/**
 * Generate a unique request ID
 */
function generateRequestId(): string {
  return `${Date.now()}-${Math.random().toString(36).slice(2, 9)}`;
}

/**
 * Send a request to the daemon and wait for response
 */
export interface SendRequestOptions {
  timeoutMs?: number;
}

export async function sendRequest(
  socketPath: string,
  request: DaemonRequest,
  options: SendRequestOptions = {},
): Promise<DaemonResponse> {
  return new Promise((resolve, reject) => {
    let buffer = '';
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let activeSocket: { end: () => void } | null = null;

    const finish = (fn: () => void) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      fn();
    };

    timer = setTimeout(() => {
      try {
        activeSocket?.end();
      } catch {
        // Ignore close errors
      }
      finish(() => reject(new Error('Daemon request timeout')));
    }, options.timeoutMs ?? getDaemonRequestTimeoutMs());

    Bun.connect({
      unix: socketPath,
      socket: {
        open(socket) {
          activeSocket = socket;
          socket.write(`${JSON.stringify(request)}\n`);
        },
        data(socket, data) {
          buffer += data.toString();
          const newline = buffer.indexOf('\n');
          if (newline === -1) return;
          const line = buffer.slice(0, newline).trim();
          buffer = buffer.slice(newline + 1);
          try {
            const response = JSON.parse(line);
            try {
              socket.end();
            } catch {
              // Ignore close errors
            }
            finish(() => resolve(response));
          } catch {
            try {
              socket.end();
            } catch {
              // Ignore close errors
            }
            finish(() => reject(new Error('Invalid response from daemon')));
          }
        },
        error(_socket, error) {
          finish(() => reject(error));
        },
        close() {
          // Connection closed
        },
        connectError(_socket, error) {
          finish(() => reject(error));
        },
      },
    });

  });
}

/**
 * Check whether a Unix domain socket path exists.
 * On Windows, existsSync() returns false for AF_UNIX socket files, while
 * accessSync() succeeds.
 */
export function socketExists(path: string): boolean {
  try {
    accessSync(path);
    return true;
  } catch {
    return false;
  }
}

/**
 * Cross-process lock preventing concurrent CLI invocations from spawning
 * duplicate daemons for the same server.
 */
function getSpawnLockPath(serverName: string): string {
  return join(getSocketDir(), `${serverName}.spawn.lock`);
}

function tryAcquireSpawnLock(serverName: string): boolean {
  const lockPath = getSpawnLockPath(serverName);
  const content = JSON.stringify({ pid: process.pid, at: Date.now() });

  try {
    mkdirSync(getSocketDir(), { recursive: true, mode: 0o700 });
    writeFileSync(lockPath, content, { flag: 'wx', mode: 0o600 });
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'EEXIST') {
      return false;
    }
  }

  // Remove a lock left behind by a dead spawner, then retry once.
  try {
    const owner = JSON.parse(readFileSync(lockPath, 'utf-8')) as {
      pid?: number;
    };
    if (typeof owner.pid === 'number' && isProcessRunning(owner.pid)) {
      return false;
    }
    unlinkSync(lockPath);
  } catch {
    return false;
  }

  try {
    writeFileSync(lockPath, content, { flag: 'wx', mode: 0o600 });
    return true;
  } catch {
    return false;
  }
}

function releaseSpawnLock(serverName: string): void {
  try {
    unlinkSync(getSpawnLockPath(serverName));
  } catch {
    // Ignore
  }
}

async function acquireSpawnLock(
  serverName: string,
  deadline: number,
): Promise<boolean> {
  while (true) {
    if (tryAcquireSpawnLock(serverName)) {
      return true;
    }
    if (Date.now() >= deadline) {
      return false;
    }
    await Bun.sleep(25);
  }
}

/**
 * Check if daemon is running and has matching config
 */
function isDaemonValid(serverName: string, config: ServerConfig): boolean {
  const socketPath = getSocketPath(serverName);
  const pidInfo = readPidFile(serverName);

  // No PID file = no daemon
  if (!pidInfo) {
    debug(`[daemon-client] No PID file for ${serverName}`);
    return false;
  }

  // Check if process is actually running
  if (!isProcessRunning(pidInfo.pid)) {
    debug(`[daemon-client] Process ${pidInfo.pid} not running, cleaning up`);
    removePidFile(serverName);
    removeSocketFile(serverName);
    return false;
  }

  // Check if config matches
  const currentHash = getConfigHash(config);
  if (pidInfo.configHash !== currentHash) {
    debug(
      `[daemon-client] Config hash mismatch for ${serverName}, killing old daemon`,
    );
    killProcess(pidInfo.pid);
    removePidFile(serverName);
    removeSocketFile(serverName);
    return false;
  }

  // Check if socket exists
  if (!socketExists(socketPath)) {
    debug(`[daemon-client] Socket missing for ${serverName}, cleaning up`);
    killProcess(pidInfo.pid);
    removePidFile(serverName);
    return false;
  }

  return true;
}

/**
 * Spawn a new daemon process for a server
 */
async function spawnDaemon(
  serverName: string,
  config: ServerConfig,
): Promise<boolean> {
  debug(`[daemon-client] Spawning daemon for ${serverName}`);

  // In source mode, run daemon.ts with the current Bun executable.
  // In compiled binaries, daemon.ts is bundled and index.ts handles --daemon.
  const daemonScript = join(import.meta.dir, 'daemon.ts');
  const isSource = existsSync(daemonScript);
  const cmd = isSource
    ? [
        process.execPath,
        'run',
        daemonScript,
        '--daemon',
        serverName,
        JSON.stringify(config),
      ]
    : [process.execPath, '--daemon', serverName, JSON.stringify(config)];

  // Spawn detached process so it survives the CLI exiting (required on Windows)
  const proc = Bun.spawn({
    cmd,
    stdout: 'pipe',
    stderr: 'ignore',
    stdin: 'ignore',
    detached: true,
    env: { ...process.env },
  });

  // Wait for daemon to signal readiness or fail
  return new Promise((resolve) => {
    let resolved = false;
    const reader = proc.stdout.getReader();

    const finish = (ok: boolean) => {
      if (resolved) return;
      resolved = true;
      clearTimeout(timer);
      if (ok) {
        // Let the daemon run detached
        proc.unref();
      } else {
        try {
          proc.kill();
        } catch {
          // Ignore
        }
      }
      reader.cancel().catch(() => {
        // Ignore
      });
      resolve(ok);
    };

    const timer = setTimeout(() => {
      if (resolved) return;
      debug(`[daemon-client] Daemon spawn timeout for ${serverName}`);
      finish(false);
    }, 5000);

    (async () => {
      const decoder = new TextDecoder();
      let buffer = '';
      try {
        while (!resolved) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          if (buffer.includes('DAEMON_READY')) {
            finish(true);
            return;
          }
        }
      } catch {
        // Fall through to failure
      }
      finish(false);
    })();

    // Check for early exit
    proc.exited.then((code) => {
      if (!resolved && code !== 0) {
        debug(`[daemon-client] Daemon exited with code ${code}`);
        finish(false);
      }
    });
  });
}

/**
 * Get or create a daemon connection for a server
 * Returns null if daemon mode fails (caller should fallback to direct connection)
 */
export async function getDaemonConnection(
  serverName: string,
  config: ServerConfig,
): Promise<DaemonConnection | null> {
  const socketPath = getSocketPath(serverName);

  // Check if valid daemon exists
  let reused = isDaemonValid(serverName, config);
  if (!reused) {
    const deadline = Date.now() + 6000;
    if (!(await acquireSpawnLock(serverName, deadline))) {
      debug(
        `[daemon-client] Timed out waiting for spawn lock for ${serverName}`,
      );
      return null;
    }
    try {
      // Another process may have spawned the daemon before we got the lock.
      reused = isDaemonValid(serverName, config);
      if (!reused) {
        const spawned = await spawnDaemon(serverName, config);
        if (!spawned) {
          debug(`[daemon-client] Failed to spawn daemon for ${serverName}`);
          return null;
        }
      }
    } finally {
      releaseSpawnLock(serverName);
    }
  }

  // Verify socket exists
  // accessSync works where existsSync fails with EACCES on Windows socket files
  if (!socketExists(socketPath)) {
    debug(`[daemon-client] Socket not found after spawn for ${serverName}`);
    return null;
  }

  // A freshly spawned daemon has already signaled readiness on its socket.
  // Only probe an existing daemon to detect a stale socket.
  if (reused) {
    try {
      const pingResponse = await sendRequest(socketPath, {
        id: generateRequestId(),
        type: 'ping',
      });

      if (!pingResponse.success) {
        debug(`[daemon-client] Ping failed for ${serverName}`);
        return null;
      }
    } catch (error) {
      debug(
        `[daemon-client] Connection test failed for ${serverName}: ${(error as Error).message}`,
      );
      return null;
    }
  }

  debug(`[daemon-client] Connected to daemon for ${serverName}`);

  // Return connection interface
  return {
    serverName,

    async listTools(): Promise<unknown> {
      const response = await sendRequest(socketPath, {
        id: generateRequestId(),
        type: 'listTools',
      });

      if (!response.success) {
        throw new Error(response.error?.message ?? 'listTools failed');
      }

      return response.data;
    },

    async callTool(
      toolName: string,
      args: Record<string, unknown>,
    ): Promise<unknown> {
      const response = await sendRequest(socketPath, {
        id: generateRequestId(),
        type: 'callTool',
        toolName,
        args,
      });

      if (!response.success) {
        throw new Error(response.error?.message ?? 'callTool failed');
      }

      return response.data;
    },

    async getInstructions(): Promise<string | undefined> {
      const response = await sendRequest(socketPath, {
        id: generateRequestId(),
        type: 'getInstructions',
      });

      if (!response.success) {
        throw new Error(response.error?.message ?? 'getInstructions failed');
      }

      return response.data as string | undefined;
    },

    async close(): Promise<void> {
      // Just disconnect, don't tell daemon to close (let it idle timeout)
      debug(`[daemon-client] Disconnecting from ${serverName} daemon`);
    },
  };
}

/**
 * Clean up any orphaned daemon processes and sockets
 * Call this on CLI startup
 */
let orphanCleanupDone = false;

export async function cleanupOrphanedDaemons(): Promise<void> {
  if (orphanCleanupDone) {
    return;
  }
  orphanCleanupDone = true;

  const socketDir = getSocketDir();

  if (!existsSync(socketDir)) {
    return;
  }

  try {
    const files = await Array.fromAsync(new Bun.Glob('*.pid').scan(socketDir));

    for (const file of files) {
      const serverName = file.replace('.pid', '');
      const pidInfo = readPidFile(serverName);

      if (pidInfo && !isProcessRunning(pidInfo.pid)) {
        debug(`[daemon-client] Cleaning up orphaned daemon: ${serverName}`);
        removePidFile(serverName);
        removeSocketFile(serverName);
      }
    }
  } catch {
    // Ignore errors during cleanup scan
  }
}
