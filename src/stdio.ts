/**
 * Reliable stdout/stderr writing, flushing, and broken-pipe handling.
 *
 * In Bun, accessing `process.stdout` (e.g. `process.stdout.isTTY`) puts fd 1
 * into non-blocking mode. Calling `console.log()` followed by
 * `setImmediate(() => process.exit(0))` can terminate the process while
 * >64 KiB of output is still buffered behind a slow pipe consumer, silently
 * truncating stdout at the OS pipe buffer size (65,536 bytes on macOS).
 *
 * Passing a callback to `stream.write(chunk, cb)` waits until Bun/Node has
 * flushed every byte of that chunk to the underlying descriptor (or surfaced
 * a broken-pipe error such as EPIPE).
 */

const BROKEN_PIPE_CODES = new Set(['EPIPE', 'ERR_STREAM_DESTROYED', 'EOF']);

interface StreamSubscriber {
  onError: (err: Error) => void;
  onClose: () => void;
}

const pendingWrites = new Set<Promise<void>>();
const streamSubscribers = new WeakMap<
  NodeJS.WriteStream,
  Set<StreamSubscriber>
>();
const handledErrors = new WeakSet<Error>();

/**
 * Return true when an error indicates the downstream pipe/stream closed early.
 */
export function isBrokenPipeError(error: unknown): boolean {
  if (!error || typeof error !== 'object') {
    return false;
  }
  const code = (error as NodeJS.ErrnoException).code;
  return typeof code === 'string' && BROKEN_PIPE_CODES.has(code);
}

/**
 * Attach one shared `'error'` and `'close'` listener per stream, multiplexing
 * events to active `writeStream` subscribers without growing listener counts.
 */
function ensureStreamListeners(
  stream: NodeJS.WriteStream,
): Set<StreamSubscriber> {
  let subscribers = streamSubscribers.get(stream);
  if (subscribers) {
    return subscribers;
  }

  subscribers = new Set<StreamSubscriber>();
  streamSubscribers.set(stream, subscribers);

  stream.on('error', (err: NodeJS.ErrnoException) => {
    if (isBrokenPipeError(err)) {
      for (const sub of [...subscribers]) {
        sub.onError(err);
      }
      return;
    }

    if (subscribers.size > 0) {
      for (const sub of [...subscribers]) {
        sub.onError(err);
      }
      return;
    }

    // Node/Bun Writable streams can invoke write(cb) with err before emitting 'error'.
    if (handledErrors.has(err)) {
      return;
    }

    // Re-throw non-pipe errors only when no other error listener exists.
    if (stream.listenerCount('error') <= 1) {
      throw err;
    }
  });

  stream.on('close', () => {
    for (const sub of [...subscribers]) {
      sub.onClose();
    }
  });

  return subscribers;
}

/**
 * Install idempotent error handlers on process.stdout and process.stderr so
 * early downstream pipe closure (e.g. `| head -n 1`) never triggers an
 * uncaught `'error'` event or stack trace.
 */
export function installBrokenPipeHandlers(): void {
  ensureStreamListeners(process.stdout);
  ensureStreamListeners(process.stderr);
}

/**
 * Write data to a writable stream and wait until it has flushed.
 *
 * Resolves `true` when written, `false` when the stream is already closed or
 * hits a broken pipe (EPIPE / ERR_STREAM_DESTROYED / EOF), and rejects on
 * other I/O errors.
 */
export function writeStream(
  stream: NodeJS.WriteStream,
  data: string | Uint8Array,
): Promise<boolean> {
  if (data.length === 0) {
    return Promise.resolve(true);
  }
  if (stream.destroyed || stream.writableEnded) {
    return Promise.resolve(false);
  }

  const subscribers = ensureStreamListeners(stream);

  const writePromise = new Promise<boolean>((resolve, reject) => {
    let settled = false;

    const subscriber: StreamSubscriber = {
      onError: (err) => fail(err),
      onClose: () => finish(false),
    };

    const cleanup = () => {
      subscribers.delete(subscriber);
    };

    const finish = (ok: boolean) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(ok);
    };

    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      handledErrors.add(err);
      cleanup();
      if (isBrokenPipeError(err)) {
        resolve(false);
        return;
      }
      reject(err);
    };

    subscribers.add(subscriber);

    try {
      stream.write(data, (err?: Error | null) => {
        if (err) {
          fail(err);
        } else {
          finish(true);
        }
      });
    } catch (err) {
      fail(err as Error);
    }
  });

  // Track in-flight writes without creating unhandled rejections for fire-and-forget callers.
  const tracked = writePromise.then(
    () => undefined,
    () => undefined,
  );
  pendingWrites.add(tracked);
  tracked.finally(() => {
    pendingWrites.delete(tracked);
  });

  return writePromise;
}

export function writeStdout(data: string | Uint8Array): Promise<boolean> {
  return writeStream(process.stdout, data);
}

export function writeStdoutLine(text = ''): Promise<boolean> {
  return writeStdout(`${text}\n`);
}

export function writeStderr(data: string | Uint8Array): Promise<boolean> {
  return writeStream(process.stderr, data);
}

export function writeStderrLine(text = ''): Promise<boolean> {
  return writeStderr(`${text}\n`);
}

/**
 * Wait for all tracked in-flight stdout/stderr writes to settle before exiting.
 */
export async function flushPendingWrites(): Promise<void> {
  while (pendingWrites.size > 0) {
    await Promise.allSettled([...pendingWrites]);
  }
}
