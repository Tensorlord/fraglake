#!/usr/bin/env node
/**
 * build-duckdb-main.mjs — one-time-per-build bootstrap for the Evidence
 * `duckdb_main` source (Phase 2: Trino -> DuckDB-native cutover).
 *
 * What it does:
 *   1. Creates `sources/duckdb_main/duckdb_main.db` (a persistent DuckDB file,
 *      regenerated on every run: built to a `.build` temp path and atomically
 *      renamed over the last-good db only after the replay + smoke check
 *      succeed) and replays the SSOT view DDL from
 *      `sql/evidence_views_duckdb/bootstrap_manifest.json` — layers `gold`
 *      (delta_scan leaves over the OVH gold Delta tables) then `views`
 *      (the 22 evidence_views, in the manifest's topological order).
 *   2. Writes `sources/duckdb_main/initialize.sql`, which the
 *      `@evidence-dev/duckdb` connector executes on every query connection:
 *      LOAD httpfs+delta and CREATE OR REPLACE SECRET for the OVH lake. DuckDB
 *      secrets are connection-scoped (never persisted into the .db file), so
 *      this per-connection re-init is mandatory — but it is cheap (no view
 *      replay, no data scan). This is the fix for the per-file `:memory:`
 *      re-init churn: the 33 CREATE VIEW statements run ONCE here, not per
 *      query file.
 *   3. Smoke-checks that the freshly built views actually return rows from
 *      the lake, and fails closed (non-zero exit) otherwise.
 *
 * Both generated artifacts (duckdb_main.db, initialize.sql) are gitignored —
 * they are environment-specific (initialize.sql embeds the OVH endpoint +
 * credentials). Run this script wherever Evidence runs (locally or in the
 * Evidence container at build/boot) with the env vars below set.
 *
 * Environment: the OVH object-storage contract, all five required, no defaults
 * (docs/development.md#configuration-and-secrets; Python components get the same
 * values through cs_platform_common.lake_access):
 *   OVH_S3_ENDPOINT_URL        https://HOST[:PORT] or bare HOST[:PORT]; the DuckDB
 *                              secret takes the bare HOST[:PORT], derived here
 *   OVH_S3_ACCESS_KEY_ID
 *   OVH_S3_SECRET_ACCESS_KEY
 *   OVH_S3_BUCKET              bound to the ${OVH_S3_BUCKET} token of the SSOT SQL
 *   OVH_S3_REGION
 * Evidence-only settings (not part of the contract):
 *   EVIDENCE_S3_PLAIN_HTTP       "true" sets USE_SSL false in the DuckDB secret. Unset
 *                                or "false" means https. Only for the VPS TLS-proxy
 *                                workaround below; no other target uses it.
 *   EVIDENCE_DUCKDB_MEMORY_LIMIT optional; when set, emitted as a SET into
 *                                initialize.sql so every Evidence query connection is
 *                                bounded, e.g. 1GB
 *
 * A missing or blank contract variable fails the build naming the variable (never a
 * value). The environment is read once, in main(), through loadConfig(); importing
 * this module reads nothing. URL_STYLE stays 'path' — OVH's S3-compatible endpoint
 * requires it.
 *
 * VPS TLS-proxy workaround (verified 2026-07-29): the linux @duckdb/node-api delta
 * extension cannot complete TLS with OVH's S3 frontend (httpfs in the same binary
 * and python-duckdb work). The VPS therefore terminates TLS in a local nginx
 * (ovh-tls-proxy; its compose reference went with the retired VPS deployment files):
 * the Evidence container sets EVIDENCE_S3_PLAIN_HTTP=true and pins the real OVH host
 * name to the proxy with extra_hosts, so requests are signed for the real host
 * (the host of OVH_S3_ENDPOINT_URL) while plain HTTP stays inside the docker network.
 *
 * Usage (from dashboards/):
 *   node scripts/build-duckdb-main.mjs
 */

import fs from "node:fs";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
// NOTE: @duckdb/node-api is imported lazily inside main() so the pure helpers
// (rewriteBucketRefs, buildSecretDdl, loadConfig) stay importable without node_modules.

const DASHBOARDS_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SOURCE_DIR = path.join(DASHBOARDS_DIR, "sources", "duckdb_main");
const DB_PATH = path.join(SOURCE_DIR, "duckdb_main.db");
// Temp build target, same dir: replay + smoke check run against this file and
// it is renamed over DB_PATH only on success, so a failed build preserves the
// last-good db. Covered by the gitignored `sources/duckdb_main/duckdb_main.db*` glob.
const DB_BUILD_PATH = `${DB_PATH}.build`;
const INIT_SQL_PATH = path.join(SOURCE_DIR, "initialize.sql");
const PORTED_DIR = path.join(DASHBOARDS_DIR, "sql", "evidence_views_duckdb");
const MANIFEST_PATH = path.join(PORTED_DIR, "bootstrap_manifest.json");

// Evidence pages read only the evidence_views surface (and its gold delta_scan
// backing views). gold_powerbi / contract / agent layers serve other consumers
// and are deliberately NOT replayed here.
const LAYERS = ["gold", "views"];

// The contract variable names (docs/development.md#configuration-and-secrets), in the
// order a missing one is reported.
const ENDPOINT_URL_VAR = "OVH_S3_ENDPOINT_URL";
const ACCESS_KEY_ID_VAR = "OVH_S3_ACCESS_KEY_ID";
const SECRET_ACCESS_KEY_VAR = "OVH_S3_SECRET_ACCESS_KEY";
const BUCKET_VAR = "OVH_S3_BUCKET";
const REGION_VAR = "OVH_S3_REGION";
const REQUIRED_VARS = [ENDPOINT_URL_VAR, ACCESS_KEY_ID_VAR, SECRET_ACCESS_KEY_VAR, BUCKET_VAR, REGION_VAR];
// Evidence-only settings, outside the contract.
const PLAIN_HTTP_VAR = "EVIDENCE_S3_PLAIN_HTTP";
const MEMORY_LIMIT_VAR = "EVIDENCE_DUCKDB_MEMORY_LIMIT";

function isBlank(value) {
  return value === undefined || value === null || String(value).trim() === "";
}

/**
 * Derive the bare HOST[:PORT] that the DuckDB S3 secret takes from the contract
 * endpoint (https://HOST[:PORT] or bare HOST[:PORT], one trailing slash tolerated).
 * http:// is rejected. Messages name the variable, never the value.
 */
function bareEndpointHost(value) {
  const text = String(value).trim();
  if (/^http:\/\//i.test(text)) {
    throw new Error(`${ENDPOINT_URL_VAR} must be https; http:// endpoints are not supported`);
  }
  const host = text.replace(/^https:\/\//i, "").replace(/\/$/, "");
  if (host === "" || /[/\s?#@]/.test(host) || host.includes("://")) {
    throw new Error(`${ENDPOINT_URL_VAR} must be https://HOST[:PORT] or HOST[:PORT]`);
  }
  return host.toLowerCase();
}

/**
 * Build the replay configuration from an environment mapping. Pure: it reads only
 * `env`, so tests inject a fake one and importing this module reads nothing. Throws,
 * naming variables but never values, when a contract variable is missing or blank.
 */
export function loadConfig(env) {
  const missing = REQUIRED_VARS.filter((name) => isBlank(env[name]));
  if (missing.length > 0) {
    throw new Error(`missing required environment variable(s): ${missing.join(", ")}`);
  }
  const plainHttp = (env[PLAIN_HTTP_VAR] ?? "").trim().toLowerCase();
  if (!["", "true", "false"].includes(plainHttp)) {
    throw new Error(`${PLAIN_HTTP_VAR} must be "true" or "false" when set`);
  }
  return {
    endpoint: bareEndpointHost(env[ENDPOINT_URL_VAR]),
    accessKey: env[ACCESS_KEY_ID_VAR].trim(),
    secretKey: env[SECRET_ACCESS_KEY_VAR].trim(),
    region: env[REGION_VAR].trim(),
    useSsl: plainHttp !== "true",
    bucket: env[BUCKET_VAR].trim(),
    memoryLimit: isBlank(env[MEMORY_LIMIT_VAR]) ? null : env[MEMORY_LIMIT_VAR].trim(),
  };
}

/** Escape a JS string for safe embedding as a single-quoted SQL literal. */
function sqlLiteral(value) {
  return `'${String(value).replaceAll("'", "''")}'`;
}

// The SSOT gold/silver DDL under sql/evidence_views_duckdb/ names no bucket: it
// carries this token (literal text, not a JS template), bound at replay time.
const BUCKET_PLACEHOLDER = "${OVH_S3_BUCKET}";

/** Bind the bucket token of a view body to the configured bucket. */
export function rewriteBucketRefs(sql, bucket) {
  return sql.replaceAll(BUCKET_PLACEHOLDER, bucket);
}

/** CREATE SECRET DDL for the configured OVH S3 endpoint. */
export function buildSecretDdl(cfg) {
  return `CREATE OR REPLACE SECRET _minio_gold (
  TYPE S3,
  KEY_ID ${sqlLiteral(cfg.accessKey)},
  SECRET ${sqlLiteral(cfg.secretKey)},
  ENDPOINT ${sqlLiteral(cfg.endpoint)},
  REGION ${sqlLiteral(cfg.region)},
  URL_STYLE 'path',
  USE_SSL ${cfg.useSsl}
);`;
}

/** The text of the generated, gitignored `initialize.sql` for `cfg`. */
export function buildInitializeSql(cfg) {
  const lines = [
    "-- GENERATED by scripts/build-duckdb-main.mjs -- do not edit, do not commit.",
    "-- Runs on every @evidence-dev/duckdb query connection (READ_ONLY .db open):",
    "-- re-establishes the connection-scoped OVH secret + extensions. The 22",
    "-- evidence_views themselves live in duckdb_main.db (built once, not per query).",
    "INSTALL httpfs; LOAD httpfs;",
    "INSTALL delta; LOAD delta;",
    buildSecretDdl(cfg),
  ];
  if (cfg.memoryLimit) {
    lines.push(`SET memory_limit=${sqlLiteral(cfg.memoryLimit)};`);
  }
  return lines.join("\n") + "\n";
}

async function main() {
  const config = loadConfig(process.env);
  const secretDdl = buildSecretDdl(config);
  const { DuckDBInstance } = await import("@duckdb/node-api");
  const manifest = JSON.parse(fs.readFileSync(MANIFEST_PATH, "utf-8"));

  // Fail closed if any manifest entry's .sql file is missing BEFORE we touch
  // the existing db file.
  const files = [];
  for (const layer of LAYERS) {
    for (const entry of manifest[layer] ?? []) {
      const sqlPath = path.join(PORTED_DIR, entry.file);
      if (!fs.existsSync(sqlPath)) {
        throw new Error(`manifest entry ${entry.file} not found under ${PORTED_DIR}`);
      }
      files.push({ layer, entry, sqlPath });
    }
  }

  // Clear any stale temp from a previously interrupted run, then build there.
  fs.rmSync(DB_BUILD_PATH, { force: true });
  fs.rmSync(`${DB_BUILD_PATH}.wal`, { force: true });

  const instance = await DuckDBInstance.create(DB_BUILD_PATH);
  const conn = await instance.connect();

  try {
    await conn.run("INSTALL httpfs; LOAD httpfs;");
    await conn.run("INSTALL delta; LOAD delta;");
    await conn.run(secretDdl);

    let created = 0;
    for (const { layer, entry, sqlPath } of files) {
      const body = rewriteBucketRefs(fs.readFileSync(sqlPath, "utf-8"), config.bucket);
      try {
        await conn.run(body);
      } catch (err) {
        throw new Error(`replay failed at layer=${layer} file=${entry.file}: ${err.message}`);
      }
      created += 1;
    }
    console.log(`replayed ${created} view definitions (${LAYERS.join(" -> ")}) into ${path.relative(DASHBOARDS_DIR, DB_PATH)}`);

    // Fail-closed smoke check: the built views must actually return rows from
    // the lake through the secret we just created.
    const smoke = await conn.runAndReadAll(
      "SELECT count(*) AS n FROM evidence_views.v_team_match_summary"
    );
    const n = Number(smoke.getRowObjectsJS()[0].n);
    if (!Number.isFinite(n) || n <= 0) {
      throw new Error(`smoke check failed: evidence_views.v_team_match_summary count(*) = ${n}`);
    }
    console.log(`smoke check: evidence_views.v_team_match_summary count(*) = ${n}`);
  } catch (err) {
    // Preserve the last-good db: drop the partial temp build before failing.
    try { conn.closeSync(); } catch { /* already closed */ }
    try { if (typeof instance.closeSync === "function") instance.closeSync(); } catch { /* already closed */ }
    fs.rmSync(DB_BUILD_PATH, { force: true });
    fs.rmSync(`${DB_BUILD_PATH}.wal`, { force: true });
    throw err;
  }

  conn.closeSync();
  // Checkpoint + close the instance so the on-disk temp file is complete before
  // it replaces DB_PATH and Evidence opens it READ_ONLY.
  if (typeof instance.closeSync === "function") instance.closeSync();

  // Replay + smoke check succeeded: atomically replace the last-good db.
  // On Windows the DuckDB file handle is released asynchronously after
  // closeSync, so retry briefly while the OS reports the temp file locked.
  for (let attempt = 1; ; attempt += 1) {
    try {
      fs.renameSync(DB_BUILD_PATH, DB_PATH);
      break;
    } catch (err) {
      if ((err.code === "EPERM" || err.code === "EBUSY") && attempt < 20) {
        await new Promise((resolve) => setTimeout(resolve, 250));
        continue;
      }
      // Replace failed: the last-good db is untouched; drop the temp build.
      fs.rmSync(DB_BUILD_PATH, { force: true });
      fs.rmSync(`${DB_BUILD_PATH}.wal`, { force: true });
      throw err;
    }
  }
  console.log(`replaced ${path.relative(DASHBOARDS_DIR, DB_PATH)} with the successful temp build`);

  fs.writeFileSync(INIT_SQL_PATH, buildInitializeSql(config), "utf-8");
  console.log(`wrote ${path.relative(DASHBOARDS_DIR, INIT_SQL_PATH)} (endpoint=${config.endpoint}, use_ssl=${config.useSsl}, bucket=${config.bucket})`);
}

// Run only when executed directly (`node scripts/build-duckdb-main.mjs`), so
// tests can import the pure helpers without triggering a build.
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    console.error(`build-duckdb-main FAILED: ${err.message}`);
    process.exit(1);
  });
}
