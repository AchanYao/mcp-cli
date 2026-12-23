import { describe, expect, test } from 'bun:test';
import { EventEmitter } from 'node:events';
import { existsSync, readFileSync } from 'node:fs';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Writable } from 'node:stream';
import { DAEMON_IPC_VERSION, getSocketDir } from '../src/config';
import { killProcess } from '../src/daemon';
import {
  flushPendingWrites,
  isBrokenPipeError,
  writeStream,
} from '../src/stdio';

const cliPath = join(import.meta.dir, '..', 'src', 'index.ts');
const fixturePath = join(import.meta.dir, 'fixtures', 'mcp-echo-server.ts');

class MockWriteStream extends EventEmitter {
  destroyed = false;
  writableEnded = false;
  written: Array<string | Uint8Array> = [];
  impl: (
    chunk: string | Uint8Array,
    cb?: (err?: Error | null) => void,
  ) => boolean;

  constructor(
    impl?: (
      chunk: string | Uint8Array,
      cb?: (err?: Error | null) => void,
    ) => boolean,
  ) {
    super();
    this.impl =
      impl ??
      ((chunk, cb) => {
        this.written.push(chunk);
        cb?.(null);
        return true;
      });
  }

  write(
    chunk: string | Uint8Array,
    cb?: (err?: Error | null) => void,
  ): boolean {
    return this.impl(chunk, cb);
  }
}

describe('stdio helpers', () => {
  test('isBrokenPipeError matches broken pipe error codes only', () => {
    expect(
      isBrokenPipeError(Object.assign(new Error('pipe'), { code: 'EPIPE' })),
    ).toBe(true);
    expect(
      isBrokenPipeError(
        Object.assign(new Error('destroyed'), { code: 'ERR_STREAM_DESTROYED' }),
      ),
    ).toBe(true);
    expect(
      isBrokenPipeError(Object.assign(new Error('eof'), { code: 'EOF' })),
    ).toBe(true);
    expect(
      isBrokenPipeError(Object.assign(new Error('disk'), { code: 'ENOSPC' })),
    ).toBe(false);
    expect(isBrokenPipeError(new Error('plain'))).toBe(false);
    expect(isBrokenPipeError(null)).toBe(false);
    expect(isBrokenPipeError('EPIPE')).toBe(false);
  });

  test('writeStream waits for async flush callback before resolving', async () => {
    let flushed = false;
    const stream = new MockWriteStream((chunk, cb) => {
      stream.written.push(chunk);
      setTimeout(() => {
        flushed = true;
        cb?.(null);
      }, 25);
      return false;
    });

    const ok = await writeStream(
      stream as unknown as NodeJS.WriteStream,
      'payload\n',
    );
    expect(ok).toBe(true);
    expect(flushed).toBe(true);
    expect(stream.written).toEqual(['payload\n']);
  });

  test('writeStream resolves false on EPIPE callback or error event', async () => {
    const epipeCbStream = new MockWriteStream((_chunk, cb) => {
      const err = Object.assign(new Error('broken pipe'), { code: 'EPIPE' });
      queueMicrotask(() => cb?.(err));
      return false;
    });

    expect(
      await writeStream(
        epipeCbStream as unknown as NodeJS.WriteStream,
        'line\n',
      ),
    ).toBe(false);

    const epipeEventStream = new MockWriteStream(() => {
      const err = Object.assign(new Error('broken pipe'), { code: 'EPIPE' });
      queueMicrotask(() => epipeEventStream.emit('error', err));
      return false;
    });

    expect(
      await writeStream(
        epipeEventStream as unknown as NodeJS.WriteStream,
        'line\n',
      ),
    ).toBe(false);
  });

  test('writeStream returns false immediately when stream is destroyed or ended', async () => {
    const destroyedStream = new MockWriteStream();
    destroyedStream.destroyed = true;
    expect(
      await writeStream(
        destroyedStream as unknown as NodeJS.WriteStream,
        'data\n',
      ),
    ).toBe(false);
    expect(destroyedStream.written).toHaveLength(0);

    const endedStream = new MockWriteStream();
    endedStream.writableEnded = true;
    expect(
      await writeStream(endedStream as unknown as NodeJS.WriteStream, 'data\n'),
    ).toBe(false);
    expect(endedStream.written).toHaveLength(0);
  });

  test('writeStream rejects on unexpected I/O errors', async () => {
    const errStream = new MockWriteStream((_chunk, cb) => {
      const err = Object.assign(new Error('no space left'), { code: 'ENOSPC' });
      queueMicrotask(() => cb?.(err));
      return false;
    });

    await expect(
      writeStream(errStream as unknown as NodeJS.WriteStream, 'data\n'),
    ).rejects.toThrow('no space left');
  });

  test('flushPendingWrites waits for tracked in-flight writes', async () => {
    let completed = false;
    const stream = new MockWriteStream((chunk, cb) => {
      stream.written.push(chunk);
      setTimeout(() => {
        completed = true;
        cb?.(null);
      }, 25);
      return false;
    });

    void writeStream(stream as unknown as NodeJS.WriteStream, 'deferred\n');
    expect(completed).toBe(false);
    await flushPendingWrites();
    expect(completed).toBe(true);
  });

  test('writeStream handles real Writable non-pipe error without uncaught rethrow', async () => {
    const err = Object.assign(new Error('disk full'), { code: 'ENOSPC' });
    const writable = new Writable({
      write(_chunk, _encoding, callback) {
        callback(err);
      },
    });

    await expect(
      writeStream(writable as unknown as NodeJS.WriteStream, 'payload\n'),
    ).rejects.toThrow('disk full');
    // Allow queued 'error' event emission on the next tick to settle cleanly
    await Bun.sleep(10);
  });

  test('concurrent writeStream calls reuse a single stream listener pair', async () => {
    const callbacks: Array<() => void> = [];
    const writable = new Writable({
      write(_chunk, _encoding, callback) {
        callbacks.push(() => callback(null));
      },
    });

    const writes = Array.from({ length: 25 }, (_, i) =>
      writeStream(writable as unknown as NodeJS.WriteStream, `line-${i}\n`),
    );

    expect(writable.listenerCount('error')).toBe(1);
    expect(writable.listenerCount('close')).toBe(1);

    // Drain queued writes sequentially as Writable invokes _write one at a time
    while (callbacks.length > 0) {
      const next = callbacks.shift();
      next?.();
      await Promise.resolve();
    }

    const results = await Promise.all(writes);
    expect(results.every(Boolean)).toBe(true);
  });
});

interface PipeRunResult {
  stdout: string;
  stderr: string;
  producerExitCode: number;
  consumerExitCode: number;
}

/**
 * Run mcp-cli with its stdout wired through a real OS pipe to a Bun consumer
 * script (using synchronous fd 0 reads so the kernel pipe buffer actually fills
 * up and triggers backpressure/EPIPE, unlike Bun.spawn's auto-draining pipe).
 */
async function runCliThroughRealPipe(options: {
  root: string;
  args: string[];
  env: Record<string, string | undefined>;
  consumerMode: 'slow' | 'epipe';
  delayMs?: number;
  earlyReadBytes?: number;
}): Promise<PipeRunResult> {
  const consumerScript = join(
    options.root,
    `consumer-${options.consumerMode}.ts`,
  );
  const stdoutFile = join(
    options.root,
    `stdout-${Date.now()}-${Math.random().toString(16).slice(2)}.bin`,
  );
  const stderrFile = join(
    options.root,
    `stderr-${Date.now()}-${Math.random().toString(16).slice(2)}.txt`,
  );
  const rcFile = join(
    options.root,
    `rc-${Date.now()}-${Math.random().toString(16).slice(2)}.txt`,
  );

  if (options.consumerMode === 'slow') {
    const delayMs = options.delayMs ?? 150;
    await writeFile(
      consumerScript,
      `
import { readSync, writeFileSync } from 'node:fs';
const chunks: Buffer[] = [];
const firstBuf = Buffer.alloc(1024);
let gotFirstChunk = false;
while (!gotFirstChunk) {
  try {
    const n = readSync(0, firstBuf, 0, firstBuf.length, null);
    if (n === 0) break;
    chunks.push(Buffer.from(firstBuf.subarray(0, n)));
    gotFirstChunk = true;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code;
    if (code === 'EAGAIN') {
      await Bun.sleep(5);
      continue;
    }
    throw err;
  }
}
// Stall after reading the first chunk so the kernel pipe buffer stays full
// mid-write regardless of producer startup latency.
if (gotFirstChunk) {
  await Bun.sleep(${delayMs});
}
const buf = Buffer.alloc(16384);
while (true) {
  try {
    const n = readSync(0, buf, 0, buf.length, null);
    if (n === 0) break;
    chunks.push(Buffer.from(buf.subarray(0, n)));
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code;
    if (code === 'EAGAIN') {
      await Bun.sleep(5);
      continue;
    }
    throw err;
  }
}
writeFileSync(${JSON.stringify(stdoutFile)}, Buffer.concat(chunks));
`,
      'utf-8',
    );
  } else {
    const earlyReadBytes = options.earlyReadBytes ?? 64;
    await writeFile(
      consumerScript,
      `
import { readSync, writeFileSync } from 'node:fs';
const target = ${earlyReadBytes};
const chunks: Buffer[] = [];
let total = 0;
const buf = Buffer.alloc(target);
while (total < target) {
  try {
    const n = readSync(0, buf, 0, target - total, null);
    if (n === 0) break;
    chunks.push(Buffer.from(buf.subarray(0, n)));
    total += n;
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code;
    if (code === 'EAGAIN') {
      await Bun.sleep(5);
      continue;
    }
    throw err;
  }
}
writeFileSync(${JSON.stringify(stdoutFile)}, Buffer.concat(chunks));
process.exit(0);
`,
      'utf-8',
    );
  }

  const env = {
    ...options.env,
    TEST_STDERR_FILE: stderrFile,
    TEST_RC_FILE: rcFile,
    TEST_CONSUMER_SCRIPT: consumerScript,
    TEST_BUN_BIN: process.execPath,
  };

  if (process.platform === 'win32') {
    // Fallback on Windows: direct spawn pipe without POSIX sh subshell
    const proc = Bun.spawn({
      cmd: [process.execPath, 'run', cliPath, ...options.args],
      stdout: 'pipe',
      stderr: 'pipe',
      stdin: 'ignore',
      env,
    });
    if (options.consumerMode === 'slow') {
      await Bun.sleep(options.delayMs ?? 150);
      const [stdout, stderr, exitCode] = await Promise.all([
        new Response(proc.stdout).text(),
        new Response(proc.stderr).text(),
        proc.exited,
      ]);
      return {
        stdout,
        stderr,
        producerExitCode: exitCode,
        consumerExitCode: 0,
      };
    }
    const reader = proc.stdout.getReader();
    const first = await reader.read();
    await reader.cancel();
    const [stderr, exitCode] = await Promise.all([
      new Response(proc.stderr).text(),
      proc.exited,
    ]);
    return {
      stdout: first.value ? new TextDecoder().decode(first.value) : '',
      stderr,
      producerExitCode: exitCode,
      consumerExitCode: 0,
    };
  }

  const proc = Bun.spawn({
    cmd: [
      'sh',
      '-c',
      '("$TEST_BUN_BIN" run "$@" </dev/null 2>"$TEST_STDERR_FILE"; printf "%s" "$?" >"$TEST_RC_FILE") | "$TEST_BUN_BIN" run "$TEST_CONSUMER_SCRIPT"',
      '_',
      cliPath,
      ...options.args,
    ],
    stdout: 'pipe',
    stderr: 'pipe',
    stdin: 'ignore',
    env,
  });

  const [shellStdout, shellStderr, consumerExitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);

  if (shellStderr) {
    throw new Error(`Pipe test harness shell stderr: ${shellStderr}`);
  }
  if (shellStdout) {
    throw new Error(`Unexpected harness shell stdout: ${shellStdout}`);
  }

  // Wait briefly in case the producer subshell writes rcFile just after consumer exits
  const deadline = Date.now() + 5000;
  let rcText = '';
  while (Date.now() < deadline) {
    if (existsSync(rcFile)) {
      rcText = (await readFile(rcFile, 'utf-8')).trim();
      if (rcText.length > 0) break;
    }
    await Bun.sleep(10);
  }

  const [stdout, stderr] = await Promise.all([
    existsSync(stdoutFile)
      ? readFile(stdoutFile, 'utf-8')
      : Promise.resolve(''),
    existsSync(stderrFile)
      ? readFile(stderrFile, 'utf-8')
      : Promise.resolve(''),
  ]);

  return {
    stdout,
    stderr,
    producerExitCode: Number.parseInt(rcText, 10),
    consumerExitCode,
  };
}

function daemonPidPathFor(root: string, serverName: string): string {
  const base =
    process.platform === 'win32'
      ? join(root, `mcp-cli-${process.getuid?.() ?? 'unknown'}`)
      : getSocketDir();
  const hash = new Bun.CryptoHasher('sha256')
    .update(serverName)
    .digest('hex')
    .slice(0, 32);
  return join(base, `ipc${DAEMON_IPC_VERSION}`, `${hash}.pid`);
}

async function stopDaemonIfRunning(pidPath: string): Promise<void> {
  if (!existsSync(pidPath)) return;
  try {
    const raw = JSON.parse(readFileSync(pidPath, 'utf-8')) as { pid?: number };
    if (typeof raw.pid === 'number') {
      killProcess(raw.pid);
      await Bun.sleep(150);
    }
  } catch {
    // Already exited
  }
}

describe('stdout pipe flush regression', () => {
  test('flushes >256 KiB JSON payload completely to a slow pipe consumer (direct mode)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-pipe-'));
    const serverName = `echo-${process.pid}-${Date.now()}`;
    const configPath = join(root, 'mcp_servers.json');
    try {
      await writeFile(
        configPath,
        JSON.stringify({
          mcpServers: {
            [serverName]: {
              command: process.execPath,
              args: [fixturePath],
            },
          },
        }),
      );

      const result = await runCliThroughRealPipe({
        root,
        args: [
          '-c',
          configPath,
          'call',
          serverName,
          'large_json',
          '{"count":400,"chunkSize":700}',
        ],
        env: {
          ...process.env,
          MCP_NO_DAEMON: '1',
        },
        consumerMode: 'slow',
        delayMs: 200,
      });

      expect(result.producerExitCode).toBe(0);
      expect(result.consumerExitCode).toBe(0);
      expect(result.stderr).toBe('');

      const byteLength = Buffer.byteLength(result.stdout, 'utf-8');
      expect(byteLength).toBeGreaterThan(256 * 1024);

      const parsed = JSON.parse(result.stdout) as {
        count: number;
        chunkSize: number;
        items: Array<{ id: number; data: string }>;
        sentinel: string;
      };
      expect(parsed.count).toBe(400);
      expect(parsed.chunkSize).toBe(700);
      expect(parsed.items).toHaveLength(400);
      expect(parsed.items[399].id).toBe(399);
      expect(parsed.items[399].data).toHaveLength(700);
      expect(parsed.sentinel).toBe('END_OF_LARGE_JSON');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }, 30000);

  test('flushes >256 KiB JSON payload completely to a slow pipe consumer (daemon mode)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-dp-'));
    const serverName = `echo-d-${process.pid}-${Date.now()}`;
    const configPath = join(root, 'mcp_servers.json');
    const pidPath = daemonPidPathFor(root, serverName);
    try {
      await writeFile(
        configPath,
        JSON.stringify({
          mcpServers: {
            [serverName]: {
              command: process.execPath,
              args: [fixturePath],
            },
          },
        }),
      );

      const { MCP_NO_DAEMON: _ignored, ...baseEnv } = process.env;
      const env: Record<string, string | undefined> = {
        ...baseEnv,
        TEMP: root,
        TMP: root,
        TMPDIR: root,
        MCP_DAEMON_TIMEOUT: '30',
      };

      const result = await runCliThroughRealPipe({
        root,
        args: [
          '-c',
          configPath,
          'call',
          serverName,
          'large_json',
          '{"count":400,"chunkSize":700}',
        ],
        env,
        consumerMode: 'slow',
        delayMs: 200,
      });

      expect(result.producerExitCode).toBe(0);
      expect(result.consumerExitCode).toBe(0);
      expect(result.stderr).toBe('');
      expect(Buffer.byteLength(result.stdout, 'utf-8')).toBeGreaterThan(
        256 * 1024,
      );

      const parsed = JSON.parse(result.stdout) as {
        count: number;
        items: Array<{ id: number; data: string }>;
        sentinel: string;
      };
      expect(parsed.count).toBe(400);
      expect(parsed.items).toHaveLength(400);
      expect(parsed.sentinel).toBe('END_OF_LARGE_JSON');
    } finally {
      await stopDaemonIfRunning(pidPath);
      await rm(root, { recursive: true, force: true });
    }
  }, 30000);

  test('exits cleanly without hanging or stack trace when downstream closes pipe early (EPIPE)', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-epipe-'));
    const serverName = `echo-ep-${process.pid}-${Date.now()}`;
    const configPath = join(root, 'mcp_servers.json');
    try {
      await writeFile(
        configPath,
        JSON.stringify({
          mcpServers: {
            [serverName]: {
              command: process.execPath,
              args: [fixturePath],
            },
          },
        }),
      );

      const result = await runCliThroughRealPipe({
        root,
        args: [
          '-c',
          configPath,
          'call',
          serverName,
          'large_json',
          '{"count":400,"chunkSize":700}',
        ],
        env: {
          ...process.env,
          MCP_NO_DAEMON: '1',
        },
        consumerMode: 'epipe',
        earlyReadBytes: 64,
      });

      expect(result.consumerExitCode).toBe(0);
      expect(result.producerExitCode).toBe(0);
      expect(result.stderr).toBe('');
      expect(result.stdout.length).toBeGreaterThan(0);
      expect(result.stdout.startsWith('{')).toBe(true);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }, 15000);

  test('flushes stderr and preserves non-zero exit code on CLI error paths', async () => {
    const root = await mkdtemp(join(tmpdir(), 'mcp-err-'));
    try {
      const result = await runCliThroughRealPipe({
        root,
        args: ['--definitely-unknown-option'],
        env: {
          ...process.env,
          MCP_NO_DAEMON: '1',
        },
        consumerMode: 'slow',
        delayMs: 50,
      });

      expect(result.producerExitCode).toBe(1);
      expect(result.stdout).toBe('');
      expect(result.stderr).toContain('UNKNOWN_OPTION');
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  }, 15000);
});
