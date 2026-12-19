import { describe, test, expect } from 'bun:test';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { existsSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { getDaemonTimeoutMs, getConfigHash } from '../src/config';
import { socketExists } from '../src/daemon-client';

describe('daemon config and timeout', () => {
  test('config hash includes nested env and headers', () => {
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
    const httpA = { url: 'https://example.com/mcp', headers: { Authorization: 'a' } };
    const httpB = { url: 'https://example.com/mcp', headers: { Authorization: 'b' } };

    expect(getConfigHash(stdioA)).not.toBe(getConfigHash(stdioB));
    expect(getConfigHash(httpA)).not.toBe(getConfigHash(httpB));
  });

  test('daemon idle timeout defaults to extended value and honors env', () => {
    const previous = process.env.MCP_DAEMON_TIMEOUT;
    try {
      delete process.env.MCP_DAEMON_TIMEOUT;
      expect(getDaemonTimeoutMs()).toBeGreaterThan(60_000);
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

describe('daemon reuse end-to-end', () => {
  test('reuses daemon, caches listTools, and exits on idle timeout', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mc-daemon-'));
    const socketBase = join(root, 't');
    await mkdir(socketBase, { recursive: true });
    const configPath = join(root, 'mcp_servers.json');
    const fixture = join(import.meta.dir, 'fixtures', 'mcp-echo-server.ts');
    await writeFile(
      configPath,
      JSON.stringify({
        mcpServers: {
          echo: {
            command: process.execPath,
            args: [fixture],
          },
        },
      }),
    );

    const cli = join(import.meta.dir, '..', 'src', 'index.ts');
    const env = {
      ...process.env,
      TEMP: socketBase,
      TMP: socketBase,
      TMPDIR: socketBase,
      MCP_DAEMON_TIMEOUT: '2',
      MCP_DEBUG: '1',
    };
    const runCli = async (args: string[]) => {
      const proc = Bun.spawn({
        cmd: [process.execPath, 'run', cli, '-c', configPath, ...args],
        stdout: 'pipe',
        stderr: 'pipe',
        env,
      });
      const [stdout, stderr] = await Promise.all([
        new Response(proc.stdout).text(),
        new Response(proc.stderr).text(),
      ]);
      const exitCode = await proc.exited;
      return { stdout, stderr, exitCode };
    };

    // On Windows the socket directory includes the os.tmpdir() path.
    const socketDir = join(
      socketBase,
      process.platform === 'win32'
        ? `mcp-cli-${process.getuid?.() ?? 'unknown'}`
        : socketBase,
    );
    // Non-Windows getSocketDir uses /tmp regardless of TMPDIR; skip path assertion there.
    const pidPath = join(socketDir, 'echo.pid');
    let daemonPid: number | undefined;

    try {
      const first = await runCli(['call', 'echo', 'echo', '{"message":"one"}']);
      expect(first.exitCode).toBe(0);
      expect(first.stdout).toContain('echo:one');
      expect(first.stderr).toContain('Spawning daemon');

      if (process.platform === 'win32') {
        expect(existsSync(pidPath)).toBe(true);
        daemonPid = JSON.parse(readFileSync(pidPath, 'utf-8')).pid;
      }

      const second = await runCli([
        'call',
        'echo',
        'echo',
        '{"message":"two"}',
      ]);
      expect(second.exitCode).toBe(0);
      expect(second.stdout).toContain('echo:two');
      expect(second.stderr).not.toContain('Spawning daemon');

      // Two info calls hit the cached listTools: fixture's listCalls stays 1.
      const infoOne = await runCli(['info', '-d', 'echo']);
      expect(infoOne.exitCode).toBe(0);
      expect(infoOne.stdout).toContain('list-call-1');

      const infoTwo = await runCli(['info', '-d', 'echo']);
      expect(infoTwo.exitCode).toBe(0);
      expect(infoTwo.stdout).toContain('list-call-1');

      if (daemonPid !== undefined) {
        expect(() => process.kill(daemonPid!, 0)).not.toThrow();
        const secondPid = JSON.parse(readFileSync(pidPath, 'utf-8')).pid;
        expect(secondPid).toBe(daemonPid);
      }

      if (process.platform === 'win32') {
        // Idle timeout is 2s; daemon should exit and remove its PID file.
        const deadline = Date.now() + 5000;
        while (Date.now() < deadline) {
          if (!existsSync(pidPath)) break;
          await Bun.sleep(100);
        }
        expect(existsSync(pidPath)).toBe(false);
        expect(() => process.kill(daemonPid!, 0)).toThrow();
        daemonPid = undefined;
      }
    } finally {
      if (daemonPid !== undefined) {
        try {
          process.kill(daemonPid, 'SIGTERM');
        } catch {
          // Already exited
        }
      }
      await Bun.sleep(100);
      await rm(root, { recursive: true, force: true });
    }
  }, 30000);
});