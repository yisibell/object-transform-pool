/* global AbortController */

import assert from "node:assert/strict";
import { once } from "node:events";
import { Duplex, Readable, Transform, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import { createTransformPool } from "object-transform-pool";

test("reuses A's worker for C while B is still running", { timeout: 2000 }, async () => {
  const pending = new Map();
  const assigned = new Map();
  let peak = 0;
  const pool = createTransformPool(
    () =>
      new Transform({
        objectMode: true,
        transform(id, _encoding, callback) {
          assigned.set(id, this);
          pending.set(id, () => {
            pending.delete(id);
            callback(null, { id });
          });
          peak = Math.max(peak, pending.size);
        },
      }),
    { concurrency: 2 },
  );
  const received = [];
  const done = pipeline(pool, async (output) => {
    for await (const { id } of output) received.push(id);
  });
  pool.write("A");
  pool.write("B");
  pool.end("C");
  try {
    assert.deepEqual([...pending.keys()], ["A", "B"]);
    pending.get("A")();
    await setImmediate();
    assert.deepEqual([...pending.keys()], ["B", "C"]);
    assert.equal(assigned.get("C"), assigned.get("A"));
    assert.equal(peak, 2);
    pending.get("C")();
    pending.get("B")();
    await done;
    assert.deepEqual(received, ["A", "C", "B"]);
  } finally {
    pool.destroy();
    await done.catch(() => {});
  }
});

test(
  "pauses and resumes scheduling when the downstream buffer fills",
  { timeout: 2000 },
  async () => {
    let started = 0;
    const pool = createTransformPool(
      () =>
        new Transform({
          objectMode: true,
          transform(item, _encoding, callback) {
            started++;
            callback(null, item);
          },
        }),
      { concurrency: 2 },
    );
    const inputs = Array.from({ length: pool.readableHighWaterMark + 100 }, (_, id) => ({ id }));
    const received = [];
    const firstWrite = Promise.withResolvers();
    const done = pipeline(
      Readable.from(inputs),
      pool,
      new Writable({
        objectMode: true,
        highWaterMark: 1,
        write(item, _encoding, callback) {
          received.push(item);
          if (received.length === 1) firstWrite.resolve(callback);
          else callback();
        },
      }),
    );

    const resume = await firstWrite.promise;
    await setImmediate();
    const startedWhilePaused = started;
    resume();
    await done;
    assert.ok(startedWhilePaused < inputs.length);
    assert.deepEqual(received, inputs);
  },
);

test("rejects a worker that is not a Node.js Transform", async () => {
  const pool = createTransformPool(() => new Duplex({ objectMode: true }));

  const sink = new Writable({ objectMode: true, write: assert.fail });
  await assert.rejects(pipeline(Readable.from([{}]), pool, sink), {
    name: "TypeError",
    message: "createTransform must return a Node.js Transform",
  });
});

test("rejects workers with object mode disabled on either side", async () => {
  for (const options of [{ readableObjectMode: true }, { writableObjectMode: true }]) {
    const worker = new Transform(options);
    const pool = createTransformPool(() => worker);
    const sink = new Writable({ objectMode: true, write: assert.fail });

    await assert.rejects(pipeline(Readable.from([{}]), pool, sink), {
      name: "TypeError",
      message:
        "createTransform must return a Transform with readable and writable object mode enabled",
    });
    assert.equal(worker.destroyed, true);
  }
});

test("rejects the pipeline when a worker emits multiple objects for one input", async () => {
  const pool = createTransformPool(
    () =>
      new Transform({
        objectMode: true,
        transform(input, _encoding, callback) {
          this.push(input);
          callback(null, { duplicate: input });
        },
      }),
    { concurrency: 2 },
  );
  const received = [];

  await assert.rejects(
    pipeline(Readable.from([{ id: 1 }]), pool, async (output) => {
      for await (const item of output) received.push(item);
    }),
    { message: "Transform emitted multiple objects for one input" },
  );
  assert.deepEqual(received, []);
});

test(
  "rejects the pipeline when a worker closes before its write callback",
  { timeout: 2000 },
  async () => {
    const pool = createTransformPool(
      () =>
        new Transform({
          objectMode: true,
          emitClose: true,
          transform() {
            // Destroy the worker without calling the transform callback.
            this.destroy();
          },
        }),
    );

    await assert.rejects(
      pipeline(Readable.from([{ id: 1 }]), pool, async (output) => {
        for await (const item of output) assert.fail(`Unexpected output: ${JSON.stringify(item)}`);
      }),
      { message: "Transform closed before its write completed" },
    );
  },
);

test("destroys busy and idle workers after a worker fails", { timeout: 2000 }, async () => {
  const failure = new Error("Worker failed");
  const workers = new Map();
  let failWrite;

  const pool = createTransformPool(
    () =>
      new Transform({
        objectMode: true,
        transform(input, _encoding, callback) {
          workers.set(input.role, this);
          if (input.role === "fail") failWrite = callback;
          if (input.role === "idle") callback(null, input);
          // Keep the busy worker's write pending until teardown.
        },
      }),
    { concurrency: 3 },
  );
  const inputs = [{ role: "fail" }, { role: "busy" }, { role: "idle" }];

  await assert.rejects(
    pipeline(Readable.from(inputs), pool, async (output) => {
      for await (const item of output) {
        assert.equal(item.role, "idle");
        assert.equal(workers.size, 3);
        assert.equal(workers.get("busy").writableLength, 1);
        assert.equal(workers.get("idle").writableLength, 0);
        assert.equal(workers.get("busy").destroyed, false);
        assert.equal(workers.get("idle").destroyed, false);
        failWrite(failure);
      }
    }),
    (error) => error === failure,
  );

  assert.equal(workers.get("busy").destroyed, true);
  assert.equal(workers.get("idle").destroyed, true);
});

test("destroys all workers after the pipeline completes", { timeout: 2000 }, async () => {
  const workers = [];
  const pending = [];
  const concurrency = 2;
  const pool = createTransformPool(
    () => {
      const worker = new Transform({
        objectMode: true,
        transform(input, _encoding, callback) {
          // Hold the first write until both workers have started.
          pending.push(() => callback(null, input));
          if (pending.length === concurrency) {
            for (const complete of pending.splice(0)) complete();
          }
        },
      });
      workers.push(worker);
      return worker;
    },
    { concurrency },
  );
  const received = [];

  await pipeline(Readable.from([{ id: 1 }, { id: 2 }]), pool, async (output) => {
    for await (const { id } of output) received.push(id);
  });

  assert.deepEqual(
    received.sort((a, b) => a - b),
    [1, 2],
  );
  assert.equal(workers.length, concurrency);
  for (const worker of workers) assert.equal(worker.destroyed, true);
});

test("destroys all workers when the pipeline is aborted", { timeout: 2000 }, async () => {
  const controller = new AbortController();
  const workers = [];
  const concurrency = 2;
  const allStarted = Promise.withResolvers();
  let started = 0;
  const pool = createTransformPool(
    () => {
      const worker = new Transform({
        objectMode: true,
        transform() {
          // Keep each write pending until the caller aborts the pipeline.
          if (++started === concurrency) allStarted.resolve();
        },
      });
      workers.push(worker);
      return worker;
    },
    { concurrency },
  );

  const completion = pipeline(
    Readable.from([{ id: 1 }, { id: 2 }]),
    pool,
    async (output) => {
      for await (const item of output) assert.fail(`Unexpected output: ${JSON.stringify(item)}`);
    },
    { signal: controller.signal },
  );

  const abortWhenReady = allStarted.promise.then(() => {
    assert.equal(workers.length, concurrency);
    for (const worker of workers) {
      assert.equal(worker.writableLength, 1);
      assert.equal(worker.destroyed, false);
    }
    controller.abort();
  });
  await Promise.all([
    assert.rejects(completion, { name: "AbortError", code: "ABORT_ERR" }),
    abortWhenReady,
  ]);

  for (const worker of workers) assert.equal(worker.destroyed, true);
});

test("reuses the same worker after it skips an input", { timeout: 2000 }, async () => {
  let workersCreated = 0;
  const processed = [];
  const received = [];
  const pool = createTransformPool(
    () => {
      workersCreated++;
      return new Transform({
        objectMode: true,
        transform(input, _encoding, callback) {
          processed.push(input.id);
          if (input.skip) callback();
          else callback(null, input);
        },
      });
    },
    { concurrency: 1 },
  );

  await pipeline(Readable.from([{ id: 1, skip: true }, { id: 2 }]), pool, async (output) => {
    for await (const item of output) received.push(item);
  });

  assert.equal(workersCreated, 1);
  assert.deepEqual(processed, [1, 2]);
  assert.deepEqual(received, [{ id: 2 }]);
});

test("replaces a worker that closes while idle", { timeout: 2000 }, async () => {
  const workers = [];
  const firstWorkerClosed = Promise.withResolvers();
  const pool = createTransformPool(
    () => {
      const worker = new Transform({
        objectMode: true,
        transform(input, _encoding, callback) {
          callback(null, input);
        },
      });
      workers.push(worker);
      return worker;
    },
    { concurrency: 1 },
  );
  const received = [];
  const inputs = [{ id: 1 }, { id: 2 }, { id: 3 }];
  const source = Readable.from(
    (async function* () {
      yield inputs[0];
      await firstWorkerClosed.promise;
      yield* inputs.slice(1);
    })(),
  );

  await pipeline(source, pool, async (output) => {
    for await (const item of output) {
      received.push(item);
      if (item.id === 1) {
        const [worker] = workers;
        const closed = once(worker, "close");
        worker.destroy();
        await closed;
        firstWorkerClosed.resolve();
      }
    }
  });

  assert.deepEqual(received, inputs);
  assert.equal(workers.length, 2);
});

test("rejects the pipeline when a worker emits an error directly", { timeout: 2000 }, async () => {
  const failure = new Error("Worker emitted an error");
  const pool = createTransformPool(
    () =>
      new Transform({
        objectMode: true,
        transform() {
          // Deliberately leave the write callback pending.
          this.emit("error", failure);
        },
      }),
  );

  await assert.rejects(
    pipeline(Readable.from([{ id: 1 }]), pool, async (output) => {
      for await (const item of output) assert.fail(`Unexpected output: ${JSON.stringify(item)}`);
    }),
    (error) => error === failure,
  );
});
