import { spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
} from "node:fs";
import { createRequire } from "node:module";
import { constants as osConstants, homedir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = dirname(fileURLToPath(import.meta.url));
const PACKAGE_DIR = resolve(__dirname, "..");
const PACKAGE_JSON = JSON.parse(readFileSync(join(PACKAGE_DIR, "package.json"), "utf8"));

export const CLI_VERSION = PACKAGE_JSON.version;
export const DEFAULT_GITHUB_REPO = "pgliven/pgliven";

/**
 * Optional map of `{ [archiveName]: sha256Hex }` populated at release publish time
 * so published npm packages verify downloaded binaries against npm-signed hashes rather
 * than trusting the remote download origin alone.
 */
export const EMBEDDED_CHECKSUMS = PACKAGE_JSON.pglivenChecksums ?? {};

const PLATFORM_TARGETS = {
  "linux:x64": {
    triple: "x86_64-unknown-linux-gnu",
    pkg: "@pgliven/cli-linux-x64",
    archive: "tar.gz",
    bin: "pgliven",
  },
  "linux:arm64": {
    triple: "aarch64-unknown-linux-gnu",
    pkg: "@pgliven/cli-linux-arm64",
    archive: "tar.gz",
    bin: "pgliven",
  },
  "darwin:x64": {
    triple: "x86_64-apple-darwin",
    pkg: "@pgliven/cli-darwin-x64",
    archive: "tar.gz",
    bin: "pgliven",
  },
  "darwin:arm64": {
    triple: "aarch64-apple-darwin",
    pkg: "@pgliven/cli-darwin-arm64",
    archive: "tar.gz",
    bin: "pgliven",
  },
  "win32:x64": {
    triple: "x86_64-pc-windows-msvc",
    pkg: "@pgliven/cli-win32-x64",
    archive: "tar.gz",
    bin: "pgliven.exe",
  },
  "win32:arm64": {
    triple: "aarch64-pc-windows-msvc",
    pkg: "@pgliven/cli-win32-arm64",
    archive: "tar.gz",
    bin: "pgliven.exe",
  },
};

export function isMuslLinux(platform = process.platform) {
  if (platform !== "linux") return false;
  try {
    const report = process.report?.getReport?.();
    const header = typeof report === "string" ? JSON.parse(report).header : report?.header;
    return !header?.glibcVersionRuntime;
  } catch {
    return false;
  }
}

export function getPlatformTarget(platform = process.platform, arch = process.arch) {
  const key = `${platform}:${arch}`;
  const target = PLATFORM_TARGETS[key];
  if (!target) {
    throw new Error(
      `Unsupported platform/arch '${key}'. Supported: ${Object.keys(PLATFORM_TARGETS).join(", ")}. ` +
        `Build from source with \`cargo build --release --manifest-path server/Cargo.toml\` and set PGLIVEN_BINARY_PATH.`,
    );
  }
  if (platform === "linux" && isMuslLinux(platform)) {
    throw new Error(
      `Alpine/musl Linux is not supported by prebuilt glibc binaries yet. ` +
        `Use a glibc-based image (e.g. debian-slim / official PGLiven Docker image) or build from source and set PGLIVEN_BINARY_PATH.`,
    );
  }
  return target;
}

export function getCacheDir(env = process.env, platform = process.platform) {
  if (env.PGLIVEN_CACHE_DIR) return env.PGLIVEN_CACHE_DIR;
  if (platform === "win32") {
    const base = env.LOCALAPPDATA || join(homedir(), "AppData", "Local");
    return join(base, "pgliven");
  }
  const base = env.XDG_CACHE_HOME || join(homedir(), ".cache");
  return join(base, "pgliven");
}

export function cachedBinaryPath(
  version = CLI_VERSION,
  target = getPlatformTarget(),
  env = process.env,
) {
  return join(getCacheDir(env), `v${version}`, target.triple, target.bin);
}

/**
 * Resolves an already-available local `pgliven` binary without hitting the network:
 * 1. `PGLIVEN_BINARY_PATH` explicit override
 * 2. Installed platform npm package (`@pgliven/cli-<os>-<arch>`)
 * 3. Monorepo source checkout relative to this package (ONLY if `server/Cargo.toml` exists — never arbitrary `cwd`!)
 * 4. Previously downloaded cache binary (`~/.cache/pgliven/v<version>/<triple>/pgliven`)
 */
export function resolveLocalBinary(options = {}) {
  const env = options.env ?? process.env;
  const cwd = options.cwd ?? process.cwd();
  const packageDir = options.packageDir ?? PACKAGE_DIR;
  const version = options.version ?? CLI_VERSION;
  const target = options.target ?? getPlatformTarget();

  if (env.PGLIVEN_BINARY_PATH) {
    const p = resolve(cwd, env.PGLIVEN_BINARY_PATH);
    if (!existsSync(p)) {
      throw new Error(`PGLIVEN_BINARY_PATH does not exist: ${p}`);
    }
    if (!statSync(p).isFile()) {
      throw new Error(`PGLIVEN_BINARY_PATH is not a file: ${p}`);
    }
    return p;
  }

  // Optional platform package (when installed via npm optionalDependencies)
  try {
    const req = createRequire(join(packageDir, "package.json"));
    const pkgPath = req.resolve(`${target.pkg}/package.json`);
    const binPath = join(dirname(pkgPath), "bin", target.bin);
    if (existsSync(binPath) && statSync(binPath).isFile()) return binPath;
  } catch {
    // Optional platform package not installed; continue fallback chain.
  }

  // Monorepo checkout convenience: strictly anchored to this package's own repo root, never cwd.
  const repoRoot = resolve(packageDir, "../..");
  if (existsSync(join(repoRoot, "server", "Cargo.toml"))) {
    let bestCandidate = null;
    let bestMtime = -1;
    for (const profile of ["release", "debug"]) {
      const candidate = join(repoRoot, "server", "target", profile, target.bin);
      if (existsSync(candidate) && statSync(candidate).isFile()) {
        const mtime = statSync(candidate).mtimeMs;
        if (mtime > bestMtime) {
          bestMtime = mtime;
          bestCandidate = candidate;
        }
      }
    }
    if (bestCandidate) return bestCandidate;
  }

  // Downloaded cache binary
  const cached = cachedBinaryPath(version, target, env);
  if (existsSync(cached) && statSync(cached).isFile()) return cached;

  return null;
}

/**
 * Parses GNU (`<sha256>  path/file` / `<sha256> *./file`) and BSD (`SHA256 (file) = <sha256>`)
 * checksum manifests, normalizing leading `./` or directory prefixes to the archive basename.
 */
export function parseChecksumFile(content, filename) {
  const wanted = basename(filename);
  for (const raw of content.split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith("#")) continue;

    // GNU coreutils / shasum format: "<64-hex>  [*]<path>"
    const gnu = line.match(/^([a-fA-F0-9]{64})\s+\*?(.+)$/);
    if (gnu) {
      const candidate = basename(gnu[2].trim().replace(/\\/g, "/"));
      if (candidate === wanted) {
        return gnu[1].toLowerCase();
      }
    }

    // BSD format: "SHA256 (<path>) = <64-hex>"
    const bsd = line.match(/^SHA256\s*\((.+)\)\s*=\s*([a-fA-F0-9]{64})$/i);
    if (bsd) {
      const candidate = basename(bsd[1].trim().replace(/\\/g, "/"));
      if (candidate === wanted) {
        return bsd[2].toLowerCase();
      }
    }
  }
  return null;
}

function formatFetchError(url, err) {
  const cause = err && typeof err === "object" && "cause" in err && err.cause ? ` (${err.cause})` : "";
  const msg = err instanceof Error ? err.message : String(err);
  return `Failed to fetch ${url}: ${msg}${cause}`;
}

function resolveTarCommand(platform = process.platform, env = process.env) {
  if (platform === "win32") {
    const systemRoot = env.SystemRoot || env.WINDIR || "C:\\Windows";
    return join(systemRoot, "System32", "tar.exe");
  }
  return "tar";
}

export async function downloadBinary(options = {}) {
  const env = options.env ?? process.env;
  const version = options.version ?? CLI_VERSION;
  const target = options.target ?? getPlatformTarget();
  const embeddedChecksums = options.embeddedChecksums ?? EMBEDDED_CHECKSUMS;
  const repo = env.PGLIVEN_GITHUB_REPO || DEFAULT_GITHUB_REPO;
  const baseUrl =
    env.PGLIVEN_RELEASE_URL?.replace(/\/+$/, "") ||
    `https://github.com/${repo}/releases/download/v${version}`;

  let parsedBase;
  try {
    parsedBase = new URL(baseUrl);
  } catch {
    throw new Error(`Invalid release URL: ${baseUrl}`);
  }

  const allowInsecure = env.PGLIVEN_ALLOW_INSECURE_DOWNLOAD === "1";
  if (parsedBase.protocol !== "https:" && !allowInsecure) {
    throw new Error(
      `Refusing to download binary over insecure protocol '${parsedBase.protocol}' (${baseUrl}). ` +
        `Use https:// or explicitly set PGLIVEN_ALLOW_INSECURE_DOWNLOAD=1 for local testing.`,
    );
  }

  const archiveName = `pgliven-v${version}-${target.triple}.${target.archive}`;
  const archiveUrl = `${baseUrl}/${archiveName}`;
  const checksumUrl = `${baseUrl}/checksums.txt`;
  const pinnedHash =
    typeof embeddedChecksums[archiveName] === "string"
      ? embeddedChecksums[archiveName].trim().toLowerCase()
      : null;

  process.stderr.write(
    `Downloading pgliven server v${version} (${target.triple}, licensed under FSL-1.1-ALv2)...\n`,
  );

  let archiveRes;
  try {
    archiveRes = await fetch(archiveUrl, { signal: AbortSignal.timeout(30_000) });
  } catch (err) {
    throw new Error(formatFetchError(archiveUrl, err));
  }

  if (!archiveRes.ok) {
    throw new Error(
      `Failed to download ${archiveUrl} (HTTP ${archiveRes.status}).\n` +
        `If you are running from a source checkout, build locally with:\n` +
        `  cargo build --release --manifest-path server/Cargo.toml\n` +
        `or point PGLIVEN_BINARY_PATH to a compiled binary.`,
    );
  }

  const archiveBytes = Buffer.from(await archiveRes.arrayBuffer());

  // Fail-closed SHA-256 verification: prefer package-pinned hash, else require remote checksums.txt.
  let expectedHash = pinnedHash;
  if (!expectedHash) {
    let checksumRes;
    try {
      checksumRes = await fetch(checksumUrl, { signal: AbortSignal.timeout(15_000) });
    } catch (err) {
      throw new Error(
        `Checksum verification required but failed: ${formatFetchError(checksumUrl, err)}`,
      );
    }
    if (!checksumRes.ok) {
      throw new Error(
        `Checksum verification required but ${checksumUrl} returned HTTP ${checksumRes.status}`,
      );
    }
    const checksumText = await checksumRes.text();
    expectedHash = parseChecksumFile(checksumText, archiveName);
    if (!expectedHash) {
      throw new Error(
        `Checksum verification failed: '${archiveName}' was not found in ${checksumUrl}`,
      );
    }
  }

  const actualHash = createHash("sha256").update(archiveBytes).digest("hex");
  if (actualHash !== expectedHash) {
    throw new Error(
      `SHA-256 mismatch for ${archiveName} (expected ${expectedHash}, got ${actualHash})`,
    );
  }

  const destBin = cachedBinaryPath(version, target, env);
  const destDir = dirname(destBin);
  mkdirSync(destDir, { recursive: true });
  const tmpDir = mkdtempSync(join(destDir, ".tmp-"));

  try {
    const tarCmd = resolveTarCommand(process.platform, env);
    // Pipe archive via stdin (`-f -`) so colons in cache paths are never parsed as remote hosts
    // and zero shell interpolation occurs on any OS (POSIX or Windows).
    const extract = spawnSync(tarCmd, ["-xzf", "-", "-C", tmpDir], {
      input: archiveBytes,
      stdio: ["pipe", "pipe", "pipe"],
    });
    if (extract.error) {
      throw new Error(`Failed to execute '${tarCmd}': ${extract.error.message}`);
    }
    if (extract.status !== 0) {
      throw new Error(`tar extraction failed: ${extract.stderr?.toString() ?? ""}`);
    }

    const extractedBin = join(tmpDir, target.bin);
    if (!existsSync(extractedBin) || !statSync(extractedBin).isFile()) {
      throw new Error(`Archive ${archiveName} did not contain expected binary '${target.bin}'`);
    }

    if (process.platform !== "win32") {
      chmodSync(extractedBin, 0o755);
    }

    try {
      renameSync(extractedBin, destBin);
    } catch (err) {
      // On Windows, a concurrent first run may have already placed `destBin`.
      if (existsSync(destBin) && statSync(destBin).isFile()) {
        return destBin;
      }
      throw err;
    }

    return destBin;
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

export async function ensureBinary(options = {}) {
  const local = resolveLocalBinary(options);
  if (local) return local;
  return downloadBinary(options);
}

export function signalExitCode(signal) {
  const num = signal ? osConstants.signals[signal] : undefined;
  return typeof num === "number" ? 128 + num : 128;
}

const FORWARDED_SIGNALS =
  process.platform === "win32"
    ? ["SIGINT", "SIGTERM"]
    : ["SIGINT", "SIGTERM", "SIGHUP", "SIGQUIT", "SIGUSR2"];

export async function runCli(argv = [], options = {}) {
  let binPath;
  try {
    binPath = await ensureBinary(options);
  } catch (err) {
    process.stderr.write(`pgliven: ${err instanceof Error ? err.message : String(err)}\n`);
    return 1;
  }

  return new Promise((resolveExit) => {
    const child = spawn(binPath, argv, {
      stdio: "inherit",
      env: options.env ?? process.env,
    });

    const handlers = FORWARDED_SIGNALS.map((sig) => {
      const fn = () => {
        try {
          child.kill(sig);
        } catch {
          // Child may already have exited.
        }
      };
      process.on(sig, fn);
      return [sig, fn];
    });

    const cleanup = () => {
      for (const [sig, fn] of handlers) {
        process.off(sig, fn);
      }
    };

    child.on("error", (err) => {
      cleanup();
      process.stderr.write(`pgliven: failed to spawn '${binPath}': ${err.message}\n`);
      resolveExit(1);
    });

    child.on("exit", (code, signal) => {
      cleanup();
      if (signal) {
        resolveExit(signalExitCode(signal));
      } else {
        resolveExit(code ?? 0);
      }
    });
  });
}
