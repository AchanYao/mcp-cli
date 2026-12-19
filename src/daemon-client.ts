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
  readdirSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { basename, dirname, join, resolve } from 'node:path';
import {
  type ServerConfig,
  debug,
  getConfigHash,
  getDaemonIpcDir,
  getDaemonRequestTimeoutMs,
  getSocketDir,
  getSpawnLockPath,
} from './config.js';
import {
  type DaemonRequest,
  type DaemonResponse,
  isCurrentDaemonIpc,
  isMcpCliDaemonProcess,
  isProcessRunning,
  killProcess,
  readLegacyPidFile,
  readPidFile,
  releaseDaemonFiles,
  releaseStalePidFile,
  removeLegacyDaemonFiles,
  removePidFile,
  removeSocketFile,
  resolveDaemonSocketPath,
  stopLegacyDaemon,
} from './daemon.js';
import {
  FrameDecoder,
  type WriteQueue,
  encodeMessage,
  enqueueFrame,
  flushFrames,
} from './framed-socket.js';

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
export async function sendDaemonRequest(
  socketPath: string,
  request: DaemonRequest,
  timeoutMs = getDaemonRequestTimeoutMs(),
): Promise<DaemonResponse> {
  const { promise, resolve, reject } = Promise.withResolvers<DaemonResponse>();
  const decoder = new FrameDecoder();
  const pendingWrites = new Map<unknown, WriteQueue>();
  let settled = false;
  let current: { end: () => void } | null = null;
  const timer = setTimeout(() => {
    finish(() => reject(new Error('Daemon request timeout')));
  }, timeoutMs);
  function finish(fn: () => void): void {
    if (settled) return;
    settled = true;
    clearTimeout(timer);
    try {
      current?.end();
    } catch {
      // Ignore
    }
    fn();
  }

  Bun.connect({
    unix: socketPath,
    socket: {
      open(socket) {
        current = socket;
        try {
          enqueueFrame(socket, encodeMessage(request), pendingWrites);
        } catch (error) {
          finish(() => reject(error));
        }
      },
      data(_socket, data) {
        const { frames, overflow } = decoder.push(data);
        if (overflow) {
          finish(() => reject(new Error('Daemon response exceeds size limit')));
          return;
        }
        if (frames.length === 0) return;
        try {
          const response = JSON.parse(
            frames[0].toString('utf8'),
          ) as DaemonResponse;
          finish(() => resolve(response));
        } catch {
          finish(() => reject(new Error('Invalid response from daemon')));
        }
      },
      drain(socket) {
        flushFrames(socket, pendingWrites);
      },
      error(_socket, error) {
        finish(() => reject(error));
      },
      close() {
        finish(() => reject(new Error('Daemon connection closed')));
      },
      connectError(_socket, error) {
        finish(() => reject(error));
      },
    },
  }).catch((error) => {
    finish(() => reject(error));
  });
  return promise;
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
function tryAcquireSpawnLock(serverName: string): boolean {
  const lockPath = getSpawnLockPath(serverName);
  const content = JSON.stringify({ pid: process.pid, at: Date.now() });

  try {
    mkdirSync(getDaemonIpcDir(), { recursive: true, mode: 0o700 });
    writeFileSync(lockPath, content, { flag: 'wx', mode: 0o600 });
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'EEXIST') {
      return false;
    }
  }

  let ownerPid: number | undefined;
  try {
    const owner = JSON.parse(readFileSync(lockPath, 'utf8')) as {
      pid?: unknown;
    };
    if (typeof owner.pid === 'number') {
      ownerPid = owner.pid;
    }
  } catch {
    // Another process may have created the file but not written it yet.
    // Treat a fresh unreadable lock as held; recover older ones.
    try {
      if (Date.now() - statSync(lockPath).mtimeMs < 1000) return false;
    } catch {
      return false;
    }
  }

  if (ownerPid !== undefined && isProcessRunning(ownerPid)) {
    return false;
  }

  try {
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
  const lockPath = getSpawnLockPath(serverName);
  try {
    const owner = JSON.parse(readFileSync(lockPath, 'utf8')) as {
      pid?: unknown;
    };
    if (owner.pid !== process.pid) return;
    unlinkSync(lockPath);
  } catch {
    // Already released
  }
}

/**
 * Check if daemon is running and has matching config
 */
export function isDaemonValid(
  serverName: string,
  config: ServerConfig,
): boolean {
  const pidInfo = readPidFile(serverName);

  // A pre-framing daemon unlinks `{name}.sock` and `{name}.pid` when it
  // exits. Do not signal the recorded pid: it may have been reused. If that
  // process is already gone, delete only those legacy names. Framed daemons
  // do not bind them, so a late unlink cannot delete the replacement.
  stopLegacyDaemon(serverName);

  // No PID file = no daemon
  if (!pidInfo) {
    debug(`[daemon-client] No PID file for ${serverName}`);
    return false;
  }

  // Check if process is actually running
  if (!isProcessRunning(pidInfo.pid)) {
    debug(`[daemon-client] Process ${pidInfo.pid} not running, cleaning up`);
    releaseDaemonFiles(
      serverName,
      pidInfo.pid,
      resolveDaemonSocketPath(serverName, pidInfo),
    );
    return false;
  }

  // Pre-framing daemons have no ipcVersion. Their socket protocol is not
  // compatible, so replace them instead of sending a framed request. Do not
  // unlink here: the exit handler of a daemon that still uses the shared
  // names would delete the replacement if we had bound there.
  if (!isCurrentDaemonIpc(pidInfo)) {
    debug(
      `[daemon-client] IPC version mismatch for ${serverName}, replacing daemon`,
    );
    signalVerifiedDaemon(pidInfo.pid);
    return false;
  }

  // Check if config matches
  const currentHash = getConfigHash(config);
  if (pidInfo.configHash !== currentHash) {
    debug(
      `[daemon-client] Config hash mismatch for ${serverName}, killing old daemon`,
    );
    signalVerifiedDaemon(pidInfo.pid);
    return false;
  }

  const socketPath = resolveDaemonSocketPath(serverName, pidInfo);
  if (!socketExists(socketPath)) {
    debug(`[daemon-client] Socket missing for ${serverName}, cleaning up`);
    signalVerifiedDaemon(pidInfo.pid);
    if (readPidFile(serverName)?.pid === pidInfo.pid) {
      removePidFile(serverName);
    }
    return false;
  }

  return true;
}

/**
 * Signal a framed daemon we can identify from its command line.
 * `kill(pid, 0)` is not identity: the pid may have been reused.
 */
function signalVerifiedDaemon(pid: number): void {
  if (!isMcpCliDaemonProcess(pid)) return;
  killProcess(pid);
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
  // Check if valid daemon exists
  let reused = isDaemonValid(serverName, config);
  if (!reused) {
    const deadline = Date.now() + 10_000;
    let acquired = false;
    while (Date.now() < deadline) {
      if (tryAcquireSpawnLock(serverName)) {
        acquired = true;
        break;
      }
      // Another process may have finished spawning while we waited.
      if (isDaemonValid(serverName, config)) {
        reused = true;
        break;
      }
      await Bun.sleep(25);
    }
    if (!acquired && !reused) {
      debug(`[daemon-client] Timed out waiting for spawn lock for ${serverName}`);
      return null;
    }
    if (acquired) {
      try {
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
  }

  const pidInfo = readPidFile(serverName);
  const socketPath = pidInfo
    ? resolveDaemonSocketPath(serverName, pidInfo)
    : null;

  // Verify socket exists
  if (!socketPath || !socketExists(socketPath)) {
    debug(`[daemon-client] Socket not found after spawn for ${serverName}`);
    return null;
  }

  // A freshly spawned daemon has already signaled readiness on its socket.
  // Only probe an existing daemon to detect a stale socket.
  if (reused) {
    try {
      const pingResponse = await sendDaemonRequest(
        socketPath,
        { id: generateRequestId(), type: 'ping' },
        5000,
      );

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
      const response = await sendDaemonRequest(socketPath, {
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
      const response = await sendDaemonRequest(socketPath, {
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
      const response = await sendDaemonRequest(socketPath, {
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
 * Server name of a flat `{name}.pid` in the socket directory.
 * `alpha.ipc1.pid` is the pre-framing record for `alpha.ipc1`, not the
 * framed record for `alpha` (those live under `ipc1/`).
 */
export function legacyServerNameFromPidFile(file: string): string {
  return basename(file).slice(0, -'.pid'.length);
}

/**
 * Paths whose parent is exactly `dir`. A scan may walk into children;
 * `ipc1/*.sock` is not a flat legacy socket, and a nested path is not a
 * framed socket.
 */
function filesDirectlyIn(dir: string, matches: string[]): string[] {
  const root = resolve(dir);
  const files: string[] = [];
  for (const match of matches) {
    const absolute = resolve(dir, match);
    if (dirname(absolute) === root) {
      files.push(absolute);
    }
  }
  return files;
}

/**
 * `*.sock` entries directly in `dir`. `Bun.Glob` does not yield socket
 * inodes, so this is a directory listing. It does not descend: a nested
 * path is not a framed socket, and `ipc1/*.sock` is not a legacy flat socket.
 */
function socketPathsIn(dir: string): string[] {
  let names: string[];
  try {
    names = readdirSync(dir);
  } catch {
    return [];
  }
  return filesDirectlyIn(
    dir,
    names.filter((name) => name.endsWith('.sock')),
  );
}

/**
 * True when a Unix socket accepts a connection. One probe gives up after
 * 200ms so a dead inode cannot hang the sweep. Never signals a process.
 */
function socketAcceptsConnection(socketPath: string): Promise<boolean> {
  const { promise, resolve } = Promise.withResolvers<boolean>();
  let settled = false;
  const finish = (alive: boolean) => {
    if (settled) return;
    settled = true;
    clearTimeout(timer);
    resolve(alive);
  };
  const timer = setTimeout(() => finish(false), 200);
  try {
    Bun.connect({
      unix: socketPath,
      socket: {
        open(socket) {
          finish(true);
          try {
            socket.end();
          } catch {
            // Ignore
          }
        },
        data() {},
        error() {
          finish(false);
        },
        connectError() {
          finish(false);
        },
      },
    }).catch(() => finish(false));
  } catch {
    finish(false);
  }
  return promise;
}

/**
 * Socket paths named by a still-running pid record in `pidFiles`.
 */
function socketsOwnedByRunningPids(pidFiles: string[]): Set<string> {
  const live = new Set<string>();
  for (const pidFile of pidFiles) {
    let info: { pid?: unknown; socketPath?: unknown };
    try {
      info = JSON.parse(readFileSync(pidFile, 'utf8')) as {
        pid?: unknown;
        socketPath?: unknown;
      };
    } catch {
      continue;
    }
    if (typeof info.pid !== 'number' || typeof info.socketPath !== 'string') {
      continue;
    }
    if (!isProcessRunning(info.pid)) {
      continue;
    }
    live.add(resolve(info.socketPath));
  }
  return live;
}

/**
 * Clean up any orphaned daemon processes and sockets
 * Call this on CLI startup
 */
export async function cleanupOrphanedDaemons(): Promise<void> {
  const socketDir = getSocketDir();

  if (!existsSync(socketDir)) {
    return;
  }

  try {
    const ipcDir = getDaemonIpcDir();
    if (existsSync(ipcDir)) {
      const current = await Array.fromAsync(new Bun.Glob('*.pid').scan(ipcDir));
      for (const file of current) {
        releaseStalePidFile(join(ipcDir, basename(file)));
      }
    }

    // Top-level `{name}.pid` files are pre-framing daemons. A name that
    // ends in `.ipc1` is still one of those flat files, not a framed record.
    const files = await Array.fromAsync(new Bun.Glob('*.pid').scan(socketDir));
    for (const file of files) {
      const serverName = legacyServerNameFromPidFile(file);
      const legacy = readLegacyPidFile(serverName);
      if (legacy && !isProcessRunning(legacy.pid)) {
        debug(
          `[daemon-client] Cleaning up orphaned legacy daemon: ${serverName}`,
        );
        removeLegacyDaemonFiles(serverName);
      }
    }

    if (existsSync(ipcDir)) {
      const pidFiles = filesDirectlyIn(
        ipcDir,
        await Array.fromAsync(new Bun.Glob('*.pid').scan(ipcDir)),
      );
      const liveSockets = socketsOwnedByRunningPids(pidFiles);
      const framedSockets = socketPathsIn(ipcDir);
      for (const socketPath of framedSockets) {
        if (liveSockets.has(resolve(socketPath))) {
          continue;
        }
        if (await socketAcceptsConnection(socketPath)) {
          continue;
        }
        removeSocketFile(socketPath);
      }
    }

    const legacySockets = socketPathsIn(socketDir);
    for (const socketPath of legacySockets) {
      const serverName = basename(socketPath).slice(0, -'.sock'.length);
      const legacy = readLegacyPidFile(serverName);
      if (legacy && isProcessRunning(legacy.pid)) {
        continue;
      }
      if (await socketAcceptsConnection(socketPath)) {
        continue;
      }
      removeSocketFile(socketPath);
    }
  } catch {
    // Ignore errors during cleanup scan
  }
}
