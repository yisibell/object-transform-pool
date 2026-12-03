import { Transform, type TransformCallback } from "node:stream";

export interface TransformPoolOptions {
  /** Maximum number of concurrent worker writes. Must be a positive integer. Defaults to 10. */
  concurrency?: number;
}

/**
 * Creates an object-mode Transform that processes independent inputs with reusable workers.
 *
 * Workers are created on demand. Each handles one input at a time. When any
 * worker finishes, its slot becomes available for the next queued input.
 * The pool emits results in completion order and waits for all active writes
 * before ending its output.
 *
 * A worker may emit one object before its write callback completes, or skip the
 * input by completing the write without output. A second object for the same
 * write, a worker error, or a close during a pending write fails the pipeline.
 *
 * @param createTransform - Factory that returns a fresh Node.js Transform with
 *   readable and writable object mode enabled. The pool validates each new worker
 *   before its first write and fails the pipeline with a TypeError for an invalid
 *   return value. Workers must keep `emitClose` enabled and produce all output during writes.
 * @param options - Pool settings, including the concurrency limit.
 * @returns An object-mode Transform that destroys its workers on completion, failure, or cancellation.
 * @throws {RangeError} At pool creation if concurrency is not a positive integer.
 */
export function createTransformPool(
  createTransform: () => Transform,
  { concurrency = 10 }: TransformPoolOptions = {},
): Transform {
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    throw new RangeError("concurrency must be a positive integer");
  }

  const idle: Transform[] = [];
  const workers = new Set<Transform>();
  let active = 0;
  let pendingWrite: TransformCallback | undefined;
  let pendingFlush: TransformCallback | undefined;

  // At capacity, Node queues further inputs until any worker completes and releases this callback.
  function releaseWrite() {
    if (pendingWrite && active < concurrency) {
      const callback = pendingWrite;
      // The callback can synchronously start the next write and install its own callback.
      pendingWrite = undefined;
      callback();
    }
  }

  const pool = new Transform({
    objectMode: true,
    transform(input, _encoding, callback) {
      active++;
      pendingWrite = callback;
      void processInput(input)
        .then(complete)
        .catch((error) => pool.destroy(error));
      releaseWrite();
    },
    flush(callback) {
      // Inputs may have been acknowledged while their workers are still producing output.
      if (active === 0) callback();
      else pendingFlush = callback;
    },
    destroy(error, callback) {
      for (const worker of workers) worker.destroy();
      workers.clear();
      idle.length = 0;
      // Node starts flush only after all write callbacks have run, so at most one is pending.
      const pending = pendingWrite ?? pendingFlush;
      pendingWrite = pendingFlush = undefined;
      pending?.(error ?? new Error("Transform pool was destroyed"));
      callback(error);
    },
  });

  function complete(output: unknown) {
    active--;
    if (pool.destroyed) return;

    // Preserve the chunk handling of the original stream-transform adapter.
    if (output != null && output !== "") {
      pool.push(typeof output === "number" ? String(output) : output);
    }
    releaseWrite();
    if (pendingFlush && active === 0) {
      const callback = pendingFlush;
      pendingFlush = undefined;
      callback();
    }
  }

  async function processInput(input: object) {
    // A worker can close between returning to the idle pool and being selected again.
    let worker = idle.pop();
    while (worker?.destroyed) {
      workers.delete(worker);
      worker = idle.pop();
    }
    if (!worker) {
      worker = createTransform();
      if (!(worker instanceof Transform)) {
        throw new TypeError("createTransform must return a Node.js Transform");
      }
      // Take ownership before checking object mode so teardown also cleans up an invalid Transform.
      workers.add(worker);
      // Handle stream errors even when they arrive outside the write callback.
      worker.on("error", (error: Error) => {
        pool.destroy(error);
      });
      if (!worker.readableObjectMode || !worker.writableObjectMode) {
        throw new TypeError(
          "createTransform must return a Transform with readable and writable object mode enabled",
        );
      }
    }

    const stream = worker;
    let output: object | null = null;
    let onClose: (() => void) | undefined;
    // Hold the output until the write succeeds so partial results stay out of the pipeline.
    const onData = (chunk: object) => {
      if (output !== null) {
        pool.destroy(new Error("Transform emitted multiple objects for one input"));
        return;
      }

      output = chunk;
    };

    try {
      await new Promise<void>((resolve, reject) => {
        // An early close can leave the write callback unsettled.
        onClose = () => reject(new Error("Transform closed before its write completed"));
        stream.once("close", onClose);
        stream.on("data", onData);
        stream.write(input, (error) => {
          if (error) reject(error);
          else resolve();
        });
      });
    } finally {
      // Remove per-write listeners before the worker can handle another input.
      stream.off("data", onData);
      if (onClose) stream.off("close", onClose);
    }

    if (!worker.destroyed && !pool.destroyed) idle.push(worker);
    return output;
  }

  return pool;
}
