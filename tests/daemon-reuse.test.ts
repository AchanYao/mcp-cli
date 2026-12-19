import { describe, expect, test } from 'bun:test';
import { existsSync, readFileSync } from 'node:fs';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  DAEMON_IPC_VERSION,
  getConfigHash,
  getDaemonRequestTimeoutMs,
  getDaemonTimeoutMs,
  getSocketDir,
} from '../src/config';
import { isProcessRunning, killProcess } from '../src/daemon';
import { socketExists } from '../src/daemon-client';

describe('daemon config and timeout', () => {
  test('config hash includes nested env, headers and args', () => {
    const stdioA = {
      command: 'node',
      args: ['server.js'],
      env: { TOKEN: 'a' },
    };
    const stdioB = {
      command: 'node',
      args: ['server.js'],
      env: { TOKEN: 'b' },
    };
    const httpA = {
      url: 'https://example.com/mcp',
      headers: { Authorization: 'a' },
    };
    const httpB = {
      url: 'https://example.com/mcp',
      headers: { Authorization: 'b' },
    };
    const argsA = { command: 'node', args: ['a.js'] };
    const argsB = { command: 'node', args: ['b.js'] };

    expect(getConfigHash(stdioA)).not.toBe(getConfigHash(stdioB));
    expect(getConfigHash(httpA)).not.toBe(getConfigHash(httpB));
    expect(getConfigHash(argsA)).not.toBe(getConfigHash(argsB));
    expect(getConfigHash({ ...httpA, headers: { ...httpA.headers } })).toBe(
      getConfigHash(httpA),
    );
    expect(
      getConfigHash({
        headers: { Authorization: 'a' },
        url: 'https://example.com/mcp',
      }),
    ).toBe(getConfigHash(httpA));
  });

  test('daemon idle timeout defaults to extended value and honors env', () => {
    const previous = process.env.MCP_DAEMON_TIMEOUT;
    try {
      delete process.env.MCP_DAEMON_TIMEOUT;
      expect(getDaemonTimeoutMs()).toBe(600_000);
      process.env.MCP_DAEMON_TIMEOUT = '42';
      expect(getDaemonTimeoutMs()).toBe(42_000);
    } finally {
      if (previous === undefined) {
        delete process.env.MCP_DAEMON_TIMEOUT;
      } else {
        process.env.MCP_DAEMON_TIMEOUT = previous;
      }
    }
  });

  test('daemon request timeout honors env and falls back to MCP_TIMEOUT', () => {
    const previousRequest = process.env.MCP_DAEMON_REQUEST_TIMEOUT;
    const previousTimeout = process.env.MCP_TIMEOUT;
    try {
      delete process.env.MCP_DAEMON_REQUEST_TIMEOUT;
      process.env.MCP_TIMEOUT = '17';
      expect(getDaemonRequestTimeoutMs()).toBe(17_000);
      process.env.MCP_DAEMON_REQUEST_TIMEOUT = '23';
      expect(getDaemonRequestTimeoutMs()).toBe(23_000);
    } finally {
      if (previousRequest === undefined) {
        delete process.env.MCP_DAEMON_REQUEST_TIMEOUT;
      } else {
        process.env.MCP_DAEMON_REQUEST_TIMEOUT = previousRequest;
      }
      if (previousTimeout === undefined) {
        delete process.env.MCP_TIMEOUT;
      } else {
        process.env.MCP_TIMEOUT = previousTimeout;
      }
    }
  });

  test('socketExists detects Unix domain socket files', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'mc-sock-'));
    const socketPath = join(dir, 'test.sock');
    const server = Bun.listen({
      unix: socketPath,
      socket: {
        data() {
          // no-op
        },
      },
    });
    try {
      expect(socketExists(socketPath)).toBe(true);
      expect(socketExists(join(dir, 'missing.sock'))).toBe(false);
    } finally {
      server.stop(true);
      await rm(dir, { recursive: true, force: true });
    }
  });
});

function ipcDirFor(root: string): string {
  const base =
    process.platform === 'win32'
      ? join(root, `mcp-cli-${process.getuid?.() ?? 'unknown'}`)
      : getSocketDir();
  return join(base, `ipc${DAEMON_IPC_VERSION}`);
}

function pidPathFor(root: string, serverName: string): string {
  const hash = new Bun.CryptoHasher('sha256')
    .update(serverName)
    .digest('hex')
    .slice(0, 32);
  return join(ipcDirFor(root), `${hash}.pid`);
}

function lockPathFor(root: string, serverName: string): string {
  const hash = new Bun.CryptoHasher('sha256')
    .update(serverName)
    .digest('hex')
    .slice(0, 32);
  return join(ipcDirFor(root), `${hash}.lock`);
}

interface CliEnv {
  configPath: string;
  root: string;
  serverName: string;
  env: Record<string, string | undefined>;
}

async function setupFixture(
  timeoutSeconds = '30',
): Promise<CliEnv & { cleanup: () => Promise<void>; cli: string }> {
  // Keep TEMP short: Windows AF_UNIX paths must stay under 108 characters.
  const root = await mkdtemp(join(tmpdir(), 'm'));
  const socketBase = root;
  const serverName = `echo-${process.pid}-${Date.now()}`;
  const configPath = join(root, 'mcp_servers.json');
  const fixture = join(import.meta.dir, 'fixtures', 'mcp-echo-server.ts');
  await writeFile(
    configPath,
    JSON.stringify({
      mcpServers: {
        [serverName]: {
          command: process.execPath,
          args: [fixture],
        },
      },
    }),
  );
  const env = {
    ...process.env,
    TEMP: socketBase,
    TMP: socketBase,
    TMPDIR: socketBase,
    MCP_DAEMON_TIMEOUT: timeoutSeconds,
    MCP_DEBUG: '1',
  };
  const cli = join(import.meta.dir, '..', 'src', 'index.ts');
  return {
    configPath,
    root,
    serverName,
    env,
    cli,
    cleanup: async () => {
      await rm(root, { recursive: true, force: true });
    },
  };
}

async function runCli(
  fixture: { cli: string; configPath: string; env: Record<string, string | undefined> },
  args: string[],
): Promise<{ stdout: string; stderr: string; exitCode: number }> {
  const proc = Bun.spawn({
    cmd: [process.execPath, 'run', fixture.cli, '-c', fixture.configPath, ...args],
    stdout: 'pipe',
    stderr: 'pipe',
    env: fixture.env,
    stdin: 'ignore',
  });
  const [stdout, stderr] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
  ]);
  const exitCode = await proc.exited;
  return { stdout, stderr, exitCode };
}

async function stopDaemon(pidPath: string): Promise<void> {
  if (!existsSync(pidPath)) return;
  try {
    const pid = readDaemonPid(pidPath);
    killProcess(pid);
    await Bun.sleep(150);
  } catch {
    // Already gone
  }
}

function readDaemonPid(pidPath: string): number {
  const raw: unknown = JSON.parse(readFileSync(pidPath, 'utf-8'));
  if (
    raw &&
    typeof raw === 'object' &&
    'pid' in raw &&
    typeof raw.pid === 'number'
  ) {
    return raw.pid;
  }
  throw new Error(`pid file has no numeric pid: ${pidPath}`);
}

describe('daemon reuse end-to-end', () => {
  test(
    'reuses daemon across CLI exits and caches listTools',
    async () => {
      const f = await setupFixture();
      const pidPath = pidPathFor(f.root, f.serverName);
      let daemonPid: number | undefined;
      try {
        const first = await runCli(f, [
          'call',
          f.serverName,
          'echo',
          '{"message":"one"}',
        ]);
        expect(first.exitCode).toBe(0);
        expect(first.stdout).toContain('echo:one');
        expect(first.stderr).toContain('Spawning daemon');

        expect(existsSync(pidPath)).toBe(true);
        daemonPid = readDaemonPid(pidPath);
        expect(isProcessRunning(daemonPid)).toBe(true);

        const second = await runCli(f, [
          'call',
          f.serverName,
          'echo',
          '{"message":"two"}',
        ]);
        expect(second.exitCode).toBe(0);
        expect(second.stdout).toContain('echo:two');
        expect(second.stderr).not.toContain('Spawning daemon');
        expect(readDaemonPid(pidPath)).toBe(daemonPid);
        expect(isProcessRunning(daemonPid)).toBe(true);

        // Two info calls hit the cached listTools: fixture's listCalls stays 1.
        const infoOne = await runCli(f, ['info', '-d', f.serverName]);
        expect(infoOne.exitCode).toBe(0);
        expect(infoOne.stdout).toContain('list-call-1');
        expect(infoOne.stderr).not.toContain('Spawning daemon');

        const infoTwo = await runCli(f, ['info', '-d', f.serverName]);
        expect(infoTwo.exitCode).toBe(0);
        expect(infoTwo.stdout).toContain('list-call-1');
        expect(infoTwo.stderr).not.toContain('Spawning daemon');
      } finally {
        await stopDaemon(pidPath);
        await f.cleanup();
      }
    },
    30000,
  );

  test(
    'recovers a stale spawn lock',
    async () => {
      const f = await setupFixture();
      const pidPath = pidPathFor(f.root, f.serverName);
      const lockPath = lockPathFor(f.root, f.serverName);
      let daemonPid: number | undefined;
      try {
        const dead = Bun.spawn(['bun', '-e', 'process.exit(0)'], {
          stdout: 'ignore',
          stderr: 'ignore',
        });
        await dead.exited;
        await mkdir(ipcDirFor(f.root), { recursive: true });
        await writeFile(
          lockPath,
          JSON.stringify({ pid: dead.pid, at: 0 }),
          'utf-8',
        );

        const result = await runCli(f, [
          'call',
          f.serverName,
          'echo',
          '{"message":"after-stale-lock"}',
        ]);
        expect(result.exitCode).toBe(0);
        expect(result.stdout).toContain('echo:after-stale-lock');
        expect(result.stderr).toContain('Spawning daemon');
        expect(existsSync(lockPath)).toBe(false);
        daemonPid = readDaemonPid(pidPath);
        expect(isProcessRunning(daemonPid)).toBe(true);
      } finally {
        await stopDaemon(pidPath);
        await f.cleanup();
      }
    },
    30000,
  );

  test(
    'idle timeout exits daemon and removes pid file',
    async () => {
      // Real daemon idle timer in another process; fake timers cannot drive it.
      const f = await setupFixture('2');
      const pidPath = pidPathFor(f.root, f.serverName);
      let daemonPid: number | undefined;
      try {
        const first = await runCli(f, [
          'call',
          f.serverName,
          'echo',
          '{"message":"idle"}',
        ]);
        expect(first.exitCode).toBe(0);
        daemonPid = readDaemonPid(pidPath);
        expect(isProcessRunning(daemonPid)).toBe(true);

        const deadline = Date.now() + 7000;
        while (Date.now() < deadline) {
          if (!existsSync(pidPath)) break;
          await Bun.sleep(100);
        }
        expect(existsSync(pidPath)).toBe(false);
        expect(isProcessRunning(daemonPid)).toBe(false);
        daemonPid = undefined;
      } finally {
        if (daemonPid !== undefined) killProcess(daemonPid);
        await Bun.sleep(100);
        await f.cleanup();
      }
    },
    30000,
  );

  test(
    'concurrent cold calls spawn one daemon and all succeed',
    async () => {
      const f = await setupFixture();
      const pidPath = pidPathFor(f.root, f.serverName);
      let daemonPid: number | undefined;
      try {
        const count = 24;
        const results = await Promise.all(
          Array.from({ length: count }, (_, index) =>
            runCli(f, [
              'call',
              f.serverName,
              'echo',
              `{"message":"c${index}"}`,
            ]),
          ),
        );

        for (const [index, result] of results.entries()) {
          expect(result.exitCode).toBe(0);
          expect(result.stdout).toContain(`echo:c${index}`);
        }
        const spawnCount = results.filter((result) =>
          result.stderr.includes('Spawning daemon'),
        ).length;
        expect(spawnCount).toBe(1);
        expect(existsSync(pidPath)).toBe(true);
        daemonPid = readDaemonPid(pidPath);
        expect(isProcessRunning(daemonPid)).toBe(true);

        const hot = await runCli(f, [
          'call',
          f.serverName,
          'echo',
          '{"message":"hot"}',
        ]);
        expect(hot.exitCode).toBe(0);
        expect(hot.stdout).toContain('echo:hot');
        expect(hot.stderr).not.toContain('Spawning daemon');
        expect(readDaemonPid(pidPath)).toBe(daemonPid);
      } finally {
        await stopDaemon(pidPath);
        await f.cleanup();
      }
    },
    60000,
  );
});