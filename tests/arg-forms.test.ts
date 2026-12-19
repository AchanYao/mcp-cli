import { describe, expect, test } from 'bun:test';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseArgs } from '../src/commands/call';
import { redactUrl } from '../src/output';

describe('call argument forms', () => {
  test('parses positional JSON', async () => {
    expect(await parseArgs('{"key":"value"}')).toEqual({ key: 'value' });
  });

  test('reads JSON from @file', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'mcp-cli-args-'));
    try {
      const file = join(dir, 'args.json');
      await writeFile(file, '{"key":"from-file"}\n', 'utf-8');
      expect(await parseArgs(`@${file}`)).toEqual({ key: 'from-file' });
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  test('missing @file is an invalid JSON argument error', async () => {
    await expect(parseArgs('@/definitely/missing/args.json')).rejects.toThrow(
      'INVALID_JSON_ARGUMENTS',
    );
  });
});

describe('redactUrl', () => {
  test('removes query credentials and userinfo', () => {
    expect(
      redactUrl(
        'http://user:pass@folio.example/api/agent/v1/mcp?apikey=secret',
      ),
    ).toBe('http://folio.example/api/agent/v1/mcp');
  });

  test('keeps a plain URL without trailing slash noise', () => {
    expect(redactUrl('http://folio.example/api/agent/v1/mcp')).toBe(
      'http://folio.example/api/agent/v1/mcp',
    );
  });
});