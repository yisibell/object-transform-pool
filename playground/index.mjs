import { Console } from "node:console";
import { readFile } from "node:fs/promises";
import { Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { fileURLToPath, URL } from "node:url";
import { inspect, styleText } from "node:util";
import awspublish from "gulp-awspublish";
import gulp from "gulp";
import rename from "gulp-rename";
import minimist from "minimist";
import { createTransformPool } from "object-transform-pool";
import { getBorderCharacters, table } from "table";
import s3Config from "./awspublish.config.cjs";

const defaultReporterStates = ["create", "update", "put", "skip", "cache", "delete"];

const argv = process.argv.slice(2);
const separator = argv.indexOf("--");
const flags = separator === -1 ? argv : argv.slice(0, separator);
const args = minimist(argv, {
  boolean: ["simulate"],
  default: { simulate: true },
  string: ["region", "bucket", "concurrency", "access-key-id", "secret-access-key"],
  alias: {
    "access-key-id": "accessKeyId",
    "secret-access-key": "secretAccessKey",
  },
});
const config = {
  ...s3Config,
  region: args.region ?? s3Config.region,
  bucket: (args.bucket ?? s3Config.bucket)?.trim(),
  accessKeyId: args["access-key-id"] ?? s3Config.accessKeyId,
  secretAccessKey: args["secret-access-key"] ?? s3Config.secretAccessKey,
};
const simulate = args.simulate || !flags.includes("--no-simulate");
const concurrency =
  args.concurrency === undefined ? (config.concurrency ?? 2) : Number(args.concurrency);
const startedAt = Date.now();
const progress = {
  destination: config.bucket ? `s3://${config.bucket}/` : "unknown",
  files: 0,
};

function printUploadResult({ success, error }) {
  const mode = simulate ? "Simulation" : "Upload";
  const status = success ? "complete" : "failed";
  const stream = success ? process.stdout : process.stderr;
  const logger = success ? console : new Console({ stdout: stream });
  const title = simulate ? "Amazon S3 Upload Summary (Simulation)" : "Amazon S3 Upload Summary";
  const heading = styleText(success ? "cyan" : "red", `── ${title} ──`, { stream });
  logger.log(`\n${styleText("bold", heading, { stream })}`);
  const summary = {
    Region: config.region || "unknown",
    Bucket: config.bucket || "unknown",
    Destination: progress.destination,
    Concurrency: concurrency,
    "Files processed": progress.files,
    "Duration (s)": (Date.now() - startedAt) / 1000,
    Status: `${mode} ${status}`,
  };
  const values = Object.values(summary).map((value) => {
    const color = typeof value === "number" ? "yellow" : "green";
    return styleText(color, inspect(value), { stream });
  });
  const resultTable = table([Object.keys(summary), values], {
    border: getBorderCharacters("norc"),
  });
  logger.log(resultTable.trimEnd());

  if (!success) logger.error(error);
}

async function upload(config, { simulate, concurrency, progress }) {
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    throw new RangeError("Concurrency must be a positive integer. Set it with --concurrency.");
  }
  if (!config.region) {
    throw new Error("S3 region is required.");
  }
  if (!config.bucket) {
    throw new Error("Specify an S3 bucket with --bucket or S3_BUCKET.");
  }

  const versionFile = new URL("./version.json", import.meta.url);
  const version = JSON.parse(await readFile(versionFile, "utf8"))?.version;
  if (typeof version !== "string" || !version.trim()) {
    throw new Error(`Version file does not contain a valid version: ${versionFile.pathname}`);
  }
  const prefix = `${config.keyPrefix ?? "nuxt/pc"}/${version}`;
  progress.destination = `s3://${config.bucket}/${prefix}/`;

  const credentials =
    config.accessKeyId && config.secretAccessKey
      ? { accessKeyId: config.accessKeyId, secretAccessKey: config.secretAccessKey }
      : undefined;
  const publisher = awspublish.create({
    region: config.region,
    params: { Bucket: config.bucket },
    credentials,
  });
  const headers = {
    "Cache-Control": "max-age=315360000, public",
    "x-amz-acl": "public-read",
    ...config.publish?.headers,
  };
  const options = { force: true, ...config.publish?.options, simulate };
  const cwd = fileURLToPath(new URL("./fixtures/", import.meta.url));
  const reporters =
    config.reporter === false
      ? []
      : [
          awspublish.reporter({
            states: config.reporter?.states ?? defaultReporterStates,
          }),
        ];

  await pipeline(
    gulp.src("**/*", { cwd, base: cwd, encoding: false }),
    rename((file) => {
      file.dirname = `${prefix}/${file.dirname}`;
    }),
    createTransformPool(() => publisher.publish(headers, options), {
      concurrency,
    }),
    ...reporters,
    new Writable({
      objectMode: true,
      write(_file, _encoding, callback) {
        progress.files++;
        callback();
      },
    }),
  );
}

try {
  await upload(config, { simulate, concurrency, progress });
  printUploadResult({ success: true });
} catch (error) {
  printUploadResult({ success: false, error });
  process.exitCode = 1;
}
