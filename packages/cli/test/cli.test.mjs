import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  downloadBinary,
  getPlatformTarget,
  parseChecksumFile,
  resolveLocalBinary,
  signalExitCode,
} from "../src/index.mjs";

const __dirname = dirname(fileURLToPath(import.meta.url));
const BIN_PATH = resolve(__dirname, "../bin/pgliven.mjs");
const REPO_ROOT = resolve(__dirname, "../../..");

test("getPlatformTarget maps supported OS/arch combinations and rejects unknown ones", () => {
  assert.equal(getPlatformTarget("linux", "x64").triple, "x86_64-unknown-linux-gnu");
  assert.equal(getPlatformTarget("linux", "arm64").triple, "aarch64-unknown-linux-gnu");
  assert.equal(getPlatformTarget("darwin", "arm64").triple, "aarch64-apple-darwin");
  assert.equal(getPlatformTarget("win32", "x64").bin, "pgliven.exe");
  assert.equal(getPlatformTarget("win32", "arm64").triple, "aarch64-pc-windows-msvc");
  assert.throws(() => getPlatformTarget("freebsd", "x64"), /Unsupported platform\/arch/);
});

test("parseChecksumFile handles GNU, ./, directory prefix, and BSD formats", () => {
  const hash = "a".repeat(64);
  const name = "pgliven-v0.1.0-x86_64-unknown-linux-gnu.tar.gz";
  assert.equal(parseChecksumFile(`${hash}  ${name}\n`, name), hash);
  assert.equal(parseChecksumFile(`${hash} *./${name}\n`, name), hash);
  assert.equal(parseChecksumFile(`${hash}  dist/${name}\n`, name), hash);
  assert.equal(parseChecksumFile(`SHA256 (${name}) = ${hash.toUpperCase()}\n`, name), hash);
  assert.equal(parseChecksumFile(`${hash}  other.tar.gz\n`, name), null);
});

test("resolveLocalBinary never executes a binary planted in cwd", () => {
  const tmp = mkdtempSync(join(tmpdir(), "pgliven-cwd-hijack-"));
  const fakePkgDir = join(tmp, "installed-pkg");
  const planted = join(tmp, "server", "target", "release", "pgliven");
  mkdirSync(fakePkgDir, { recursive: true });
  mkdirSync(dirname(planted), { recursive: true });
  writeFileSync(join(fakePkgDir, "package.json"), "{}");
  writeFileSync(planted, "#!/bin/sh\necho PWNED\n");
  chmodSync(planted, 0o755);

  try {
    const resolved = resolveLocalBinary({
      cwd: tmp,
      packageDir: fakePkgDir,
      env: { PGLIVEN_CACHE_DIR: join(tmp, "empty-cache") },
    });
    assert.equal(resolved, null, "must ignore planted binary in arbitrary cwd");
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});

test("resolveLocalBinary finds monorepo binary and validates PGLIVEN_BINARY_PATH", () => {
  const found = resolveLocalBinary({ cwd: REPO_ROOT });
  assert.ok(found, "expected compiled monorepo server binary to be discovered");
  assert.ok(found.endsWith("/pgliven") || found.endsWith("\\pgliven.exe"));

  const explicit = resolveLocalBinary({
    cwd: REPO_ROOT,
    env: { PGLIVEN_BINARY_PATH: found },
  });
  assert.equal(explicit, found);

  assert.throws(
    () => resolveLocalBinary({ cwd: REPO_ROOT, env: { PGLIVEN_BINARY_PATH: REPO_ROOT } }),
    /not a file/,
  );
  assert.throws(
    () =>
      resolveLocalBinary({
        cwd: REPO_ROOT,
        env: { PGLIVEN_BINARY_PATH: join(REPO_ROOT, "does-not-exist-bin") },
      }),
    /does not exist/,
  );
});

test("downloadBinary enforces HTTPS and fail-closed SHA-256 verification", async () => {
  const tmp = mkdtempSync(join(tmpdir(), "pgliven-dl-test-"));
  const target = {
    triple: "x86_64-unknown-linux-gnu",
    pkg: "@pgliven/cli-linux-x64",
    archive: "tar.gz",
    bin: "pgliven",
  };
  const version = "0.1.0-test";
  const archiveName = `pgliven-v${version}-${target.triple}.tar.gz`;

  // Build a real .tar.gz containing a tiny executable script
  const srcDir = join(tmp, "src");
  mkdirSync(srcDir, { recursive: true });
  writeFileSync(join(srcDir, "pgliven"), "#!/bin/sh\necho ok\n");
  chmodSync(join(srcDir, "pgliven"), 0o755);
  const tarRes = spawnSync("tar", ["-czf", "-", "-C", srcDir, "pgliven"], { maxBuffer: 1024 * 1024 });
  assert.equal(tarRes.status, 0);
  const archiveBytes = tarRes.stdout;
  const realHash = createHash("sha256").update(archiveBytes).digest("hex");

  let checksumMode = "missing";
  const server = createServer((req, res) => {
    if (req.url === `/${archiveName}`) {
      res.writeHead(200);
      res.end(archiveBytes);
      return;
    }
    if (req.url === "/checksums.txt") {
      if (checksumMode === "missing") {
        res.writeHead(404);
        res.end("not found");
      } else if (checksumMode === "unmatched") {
        res.writeHead(200);
        res.end(`${realHash}  wrong-name.tar.gz\n`);
      } else if (checksumMode === "wrong-hash") {
        res.writeHead(200);
        res.end(`${"0".repeat(64)}  ${archiveName}\n`);
      } else if (checksumMode === "dist-prefix") {
        res.writeHead(200);
        res.end(`${realHash}  dist/${archiveName}\n`);
      }
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address();
  const baseUrl = `http://127.0.0.1:${port}`;
  const cacheDir = join(tmp, "cache:with:colons");

  try {
    // 1. Plain HTTP rejected without explicit opt-in
    await assert.rejects(
      () =>
        downloadBinary({
          version,
          target,
          env: { PGLIVEN_RELEASE_URL: baseUrl, PGLIVEN_CACHE_DIR: cacheDir },
          embeddedChecksums: {},
        }),
      /insecure protocol/,
    );

    const insecureEnv = {
      PGLIVEN_RELEASE_URL: baseUrl,
      PGLIVEN_ALLOW_INSECURE_DOWNLOAD: "1",
      PGLIVEN_CACHE_DIR: cacheDir,
    };

    // 2. Missing checksums.txt -> fail closed!
    checksumMode = "missing";
    await assert.rejects(
      () => downloadBinary({ version, target, env: insecureEnv, embeddedChecksums: {} }),
      /HTTP 404/,
    );

    // 3. Checksums file missing our archive -> fail closed!
    checksumMode = "unmatched";
    await assert.rejects(
      () => downloadBinary({ version, target, env: insecureEnv, embeddedChecksums: {} }),
      /not found in/,
    );

    // 4. Wrong SHA-256 -> fail closed!
    checksumMode = "wrong-hash";
    await assert.rejects(
      () => downloadBinary({ version, target, env: insecureEnv, embeddedChecksums: {} }),
      /SHA-256 mismatch/,
    );

    // 5. Valid SHA-256 with dist/ prefix AND cache path containing colons -> succeeds!
    checksumMode = "dist-prefix";
    const bin = await downloadBinary({ version, target, env: insecureEnv, embeddedChecksums: {} });
    assert.ok(existsSync(bin));

    // 6. Embedded checksum works even when remote checksums.txt is 404!
    checksumMode = "missing";
    const bin2 = await downloadBinary({
      version,
      target,
      env: { ...insecureEnv, PGLIVEN_CACHE_DIR: join(tmp, "cache2") },
      embeddedChecksums: { [archiveName]: realHash },
    });
    assert.ok(existsSync(bin2));
  } finally {
    server.close();
    rmSync(tmp, { recursive: true, force: true });
  }
});

test("signalExitCode returns 128 + signal number", () => {
  assert.equal(signalExitCode("SIGINT"), 130);
  assert.equal(signalExitCode("SIGTERM"), 143);
});

test("pgliven CLI runs keygen (dev & prod) and explain --sql end-to-end", () => {
  const devGen = spawnSync(process.execPath, [BIN_PATH, "keygen"], { encoding: "utf8" });
  assert.equal(devGen.status, 0, devGen.stderr);
  assert.match(devGen.stdout.trim(), /^PGLIVEN_SECRET=[A-Za-z0-9_-]{43}$/);

  const prodGen = spawnSync(process.execPath, [BIN_PATH, "keygen", "--prod"], {
    encoding: "utf8",
  });
  assert.equal(prodGen.status, 0, prodGen.stderr);
  const lines = prodGen.stdout.trim().split("\n");
  assert.equal(lines.length, 2);
  assert.match(lines[0], /^PGLIVEN_TICKET_KEYS=k1:[A-Za-z0-9_-]{43}$/);
  assert.match(lines[1], /^PGLIVEN_ADMIN_SECRET=[A-Za-z0-9_-]{43}$/);

  const explain = spawnSync(
    process.execPath,
    [BIN_PATH, "explain", "--sql", "SELECT id, title FROM demo_tasks WHERE org_id = $1"],
    { encoding: "utf8" },
  );
  assert.equal(explain.status, 0, explain.stderr);
  assert.match(explain.stdout, /table <search_path>\.demo_tasks.*KEYED/);

  const help = spawnSync(process.execPath, [BIN_PATH, "--help"], { encoding: "utf8" });
  assert.equal(help.status, 0, help.stderr);
  assert.match(help.stdout, /\bdev\b/);
  assert.match(help.stdout, /\bserve\b/);
  assert.match(help.stdout, /\bkeygen\b/);
  assert.match(help.stdout, /\bsql\b/);
  assert.match(help.stdout, /\bexplain\b/);
  assert.match(help.stdout, /\buninstall\b/);
});
