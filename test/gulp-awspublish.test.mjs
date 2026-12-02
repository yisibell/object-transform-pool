import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { pipeline } from "node:stream/promises";
import { setTimeout } from "node:timers";
import { setImmediate } from "node:timers/promises";
import { test } from "node:test";
import { fileURLToPath, URL } from "node:url";
import awspublish from "gulp-awspublish";
import gulp from "gulp";
import rename from "gulp-rename";
import { createTransformPool } from "object-transform-pool";

const concurrency = 2;
const cwd = fileURLToPath(new URL("../", import.meta.url));
const files = ["README.md", "package.json", "playground/fixtures/first.txt", "tsconfig.json"];
const prefix = "nuxt/pc/production/test-version";
const existingFile = "README.md";
const existingKey = `${prefix}/${existingFile}`;
const existingDigest = createHash("md5")
  .update(readFileSync(join(cwd, existingFile)))
  .digest("hex");
const existingETag = `"${existingDigest}"`;
const cacheControl = "max-age=315360000, public";

function createUploadDemo({ failedHead, failedPut, inputFiles = files, beforeHeadResponse } = {}) {
  const publisher = awspublish.create({
    region: "us-east-1",
    params: { Bucket: "object-transform-pool-demo" },
    credentials: { accessKeyId: "demo", secretAccessKey: "demo" },
  });

  const failure = Object.assign(new Error("Simulated S3 request failed"), {
    $response: { statusCode: 500 },
  });
  const missing = Object.assign(new Error("Not Found"), { $response: { statusCode: 404 } });
  const stats = { active: 0, peak: 0, streams: 0, heads: [], puts: [], uploaded: [] };
  const firstUploads = Promise.withResolvers();
  if (failedHead || failedPut) firstUploads.resolve();

  // Keep the actual Gulp streams and simulate both S3 request types.
  publisher.client.headObject = ({ Key }, callback) => {
    stats.heads.push(Key);
    setTimeout(async () => {
      await beforeHeadResponse?.(Key);
      if (Key === failedHead) callback(failure);
      else if (Key === existingKey) callback(null, { ETag: existingETag });
      else callback(missing);
    }, 5);
  };

  publisher.client.putObject = ({ Key, ACL, CacheControl }, callback) => {
    stats.puts.push({ Key, ACL, CacheControl });
    stats.active++;
    stats.peak = Math.max(stats.peak, stats.active);
    if (stats.active === concurrency) firstUploads.resolve();

    // Let the first two uploads overlap regardless of fixture read timing.
    void firstUploads.promise.then(() => {
      stats.active--;
      if (Key === failedPut) {
        callback(failure);
        return;
      }

      stats.uploaded.push(Key);
      callback(null, {});
    });
  };

  const upload = createTransformPool(
    () => {
      stats.streams++;
      return publisher.publish(
        { "Cache-Control": cacheControl, "x-amz-acl": "public-read" },
        { force: true },
      );
    },
    { concurrency },
  );

  const output = [];
  const done = pipeline(
    gulp.src(inputFiles, { cwd, base: cwd, encoding: false }),
    rename((file) => {
      file.dirname = `${prefix}/${file.dirname}`;
    }),
    upload,
    awspublish.reporter(),
    async (source) => {
      for await (const file of source) output.push({ key: file.s3.path, state: file.s3.state });
    },
  );

  return { done, failure, output, stats, upload };
}

test(
  "uploads every file and reuses a bounded number of publish streams",
  { timeout: 2000 },
  async () => {
    const { done, output, stats } = createUploadDemo();
    await done;

    const expected = files.map((file) => `${prefix}/${file}`).sort();
    assert.deepEqual(stats.heads.sort(), expected);
    assert.deepEqual(stats.puts.map(({ Key }) => Key).sort(), expected);
    for (const { ACL, CacheControl } of stats.puts) {
      assert.equal(ACL, "public-read");
      assert.equal(CacheControl, cacheControl);
    }
    assert.deepEqual(stats.uploaded.sort(), expected);
    assert.deepEqual(output.map(({ key }) => key).sort(), expected);
    for (const { key, state } of output) {
      assert.equal(state, key === existingKey ? "update" : "create");
    }
    assert.equal(stats.active, 0);
    assert.equal(stats.peak, concurrency);
    assert.equal(stats.streams, concurrency);
  },
);

test("rejects the entire pipeline when one S3 write fails", async () => {
  const failedPut = `${prefix}/package.json`;
  const { done, failure, output, stats } = createUploadDemo({ failedPut });

  await assert.rejects(done, (error) => error === failure);
  assert.ok(stats.heads.includes(failedPut));
  assert.ok(stats.puts.some(({ Key }) => Key === failedPut));
  assert.ok(output.every(({ key }) => key !== failedPut));
});

test("rejects the pipeline and skips the write when an S3 HEAD fails", async () => {
  const failedHead = `${prefix}/package.json`;
  const { done, failure, stats } = createUploadDemo({ failedHead });

  await assert.rejects(done, (error) => error === failure);
  assert.ok(stats.heads.includes(failedHead));
  assert.ok(stats.puts.every(({ Key }) => Key !== failedHead));
});

test("a pending HEAD can start a PUT after the pipeline fails", { timeout: 2000 }, async () => {
  const failedPut = existingKey;
  const pendingKey = `${prefix}/package.json`;
  const pendingHeadStarted = Promise.withResolvers();
  const releasePendingHead = Promise.withResolvers();

  const { done, failure, stats, upload } = createUploadDemo({
    failedPut,
    inputFiles: [existingFile, "package.json"],
    beforeHeadResponse(key) {
      // The failing PUT can start once the other worker is waiting on HEAD.
      if (key === failedPut) return pendingHeadStarted.promise;
      pendingHeadStarted.resolve();
      return releasePendingHead.promise;
    },
  });

  try {
    await assert.rejects(done, (error) => error === failure);
    assert.equal(upload.destroyed, true);
    assert.deepEqual(stats.heads.slice().sort(), [failedPut, pendingKey].sort());
    assert.deepEqual(
      stats.puts.map(({ Key }) => Key),
      [failedPut],
    );
  } finally {
    releasePendingHead.resolve();
  }

  await setImmediate();
  assert.deepEqual(
    stats.puts.map(({ Key }) => Key),
    [failedPut, pendingKey],
  );
});
