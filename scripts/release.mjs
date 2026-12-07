#!/usr/bin/env node
/**
 * One-command lockstep release helper for PGLiven.
 *
 * Usage:
 *   pnpm release 0.1.0
 *   pnpm release patch | minor | major
 *   pnpm release 0.1.1 --dry-run
 */
import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = dirname(fileURLToPath(import.meta.url));
const ROOT = resolve(__dirname, "..");

const args = process.argv.slice(2);
const dryRun = args.includes("--dry-run");
const noPush = args.includes("--no-push");
const rawTarget = args.find((a) => !a.startsWith("-"));

function fail(msg) {
  console.error(`\x1b[31mError:\x1b[0m ${msg}`);
  process.exit(1);
}

function run(cmd, cmdArgs, opts = {}) {
  return execFileSync(cmd, cmdArgs, {
    cwd: ROOT,
    encoding: "utf8",
    stdio: opts.capture ? ["ignore", "pipe", "pipe"] : "inherit",
  });
}

if (!rawTarget) {
  fail("Usage: pnpm release <version | patch | minor | major> [--dry-run] [--no-push]");
}

const cargoTomlPath = join(ROOT, "server", "Cargo.toml");
const cargoToml = readFileSync(cargoTomlPath, "utf8");
const currentMatch = cargoToml.match(/^version\s*=\s*"([^"]+)"/m);
if (!currentMatch) {
  fail("Could not parse current version from server/Cargo.toml");
}
const currentVersion = currentMatch[1];

function bumpSemver(current, bump) {
  const m = current.match(/^(\d+)\.(\d+)\.(\d+)/);
  if (!m) fail(`Current version '${current}' is not standard semver`);
  let [major, minor, patch] = [Number(m[1]), Number(m[2]), Number(m[3])];
  if (bump === "patch") patch += 1;
  else if (bump === "minor") {
    minor += 1;
    patch = 0;
  } else if (bump === "major") {
    major += 1;
    minor = 0;
    patch = 0;
  }
  return `${major}.${minor}.${patch}`;
}

const targetVersion = ["patch", "minor", "major"].includes(rawTarget)
  ? bumpSemver(currentVersion, rawTarget)
  : rawTarget.replace(/^v/, "");

if (!/^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/.test(targetVersion)) {
  fail(`Invalid semver version '${rawTarget}' (expected e.g. 0.1.0, 0.2.0-rc.1, patch, minor, major)`);
}

const tag = `v${targetVersion}`;

// Safety checks on git state
if (!dryRun) {
  const status = run("git", ["status", "--porcelain"], { capture: true }).trim();
  if (status) {
    fail("Working tree has uncommitted changes. Commit or stash them before releasing.");
  }
  const existingTag = run("git", ["tag", "-l", tag], { capture: true }).trim();
  if (existingTag === tag) {
    fail(`Git tag '${tag}' already exists.`);
  }
}

const packageJsonPaths = [
  ...readdirSync(join(ROOT, "packages"), { withFileTypes: true })
    .filter((d) => d.isDirectory())
    .map((d) => join(ROOT, "packages", d.name, "package.json")),
  join(ROOT, "apps", "example-next", "package.json"),
];

console.log(`Releasing PGLiven ${currentVersion} -> ${targetVersion} (tag ${tag})${dryRun ? " [DRY RUN]" : ""}`);

// 1. Update server/Cargo.toml
const nextCargoToml = cargoToml.replace(
  /^(version\s*=\s*)"[^"]+"/m,
  `$1"${targetVersion}"`,
);
const changedFiles = [];
if (nextCargoToml !== cargoToml) {
  changedFiles.push("server/Cargo.toml");
  if (!dryRun) writeFileSync(cargoTomlPath, nextCargoToml);
}

// 2. Update all package.json files
for (const pkgPath of packageJsonPaths) {
  const raw = readFileSync(pkgPath, "utf8");
  const json = JSON.parse(raw);
  if (json.version !== targetVersion) {
    json.version = targetVersion;
    const rel = pkgPath.slice(ROOT.length + 1);
    changedFiles.push(rel);
    if (!dryRun) writeFileSync(pkgPath, `${JSON.stringify(json, null, 2)}\n`);
  }
}

// 3. Keep server/Cargo.lock in sync when server/Cargo.toml version changed
if (changedFiles.includes("server/Cargo.toml") && !dryRun) {
  run("cargo", ["update", "--manifest-path", "server/Cargo.toml", "--workspace", "--offline"]);
  changedFiles.push("server/Cargo.lock");
}

if (dryRun) {
  console.log("Would update:", changedFiles.length > 0 ? changedFiles.join(", ") : "(already at target version)");
  console.log(`Would create git tag ${tag} and push origin main --follow-tags`);
  process.exit(0);
}

// 4. Commit (only if version files changed) + tag + push
if (changedFiles.length > 0) {
  run("git", ["add", ...changedFiles]);
  run("git", ["commit", "-m", `release: ${tag}`]);
}

run("git", ["tag", "-a", tag, "-m", `Release ${tag}`]);

if (!noPush) {
  run("git", ["push", "origin", "HEAD", "--follow-tags"]);
  console.log(`\nPushed ${tag}! Watch the release workflow on GitHub Actions.`);
} else {
  console.log(`\nCreated local commit/tag ${tag} (--no-push). Push with: git push origin HEAD --follow-tags`);
}
