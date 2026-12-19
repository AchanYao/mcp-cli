import { describe, test, expect } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { sendRequest } from '../src/daemon-client';

describe('daemon sendRequest', () => {
  test('buffers fragmented newline-delimited responses', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'mcp-cli-daemon-'));
    const socketPath = join(dir, 'test.sock');
    const server = Bun.listen({
      unix: socketPath,
      socket: {
        data(socket) {
          const response = `${JSON.stringify({ id: 'x', success: true, data: { text: 'ok' } })}\n`;
          socket.write(response.slice(0, 12));
          setTimeout(() => socket.write(response.slice(12)), 10);
        },
      },
    });
    try {
      const response = await sendRequest(socketPath, { id: 'x', type: 'ping' });
      expect(response.success).toBe(true);
      expect(response.data).toEqual({ text: 'ok' });
    } finally {
      server.stop(true);
      await rm(dir, { recursive: true, force: true });
    }
  });

  test('allows a response slower than the old 5 second limit', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'mcp-cli-daemon-slow-'));
    const socketPath = join(dir, 'test.sock');
    const server = Bun.listen({
      unix: socketPath,
      socket: {
        data(socket) {
          setTimeout(() => {
            socket.write(`${JSON.stringify({ id: 'slow', success: true, data: 'done' })}\n`);
          }, 5200);
        },
      },
    });
    try {
      const response = await sendRequest(socketPath, { id: 'slow', type: 'ping' });
      expect(response.success).toBe(true);
      expect(response.data).toBe('done');
    } finally {
      server.stop(true);
      await rm(dir, { recursive: true, force: true });
    }
  }, 10000);

  test('times out when no response arrives before the request timeout', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'mcp-cli-daemon-timeout-'));
    const socketPath = join(dir, 'test.sock');
    const server = Bun.listen({
      unix: socketPath,
      socket: {
        data() {
          // never respond
        },
      },
    });
    try {
      await expect(
        sendRequest(socketPath, { id: 'timeout', type: 'ping' }, { timeoutMs: 50 }),
      ).rejects.toThrow('Daemon request timeout');
    } finally {
      server.stop(true);
      await rm(dir, { recursive: true, force: true });
    }
  }, 2000);
});
