/**
 * Centralized naming constants so the working brand ("PGLiven")
 * can be renamed cleanly in one place before public release.
 */
export const BRAND = {
  appName: "pgliven",
  schemaName: "pgliven",
  envPrefix: "PGLIVEN",
  defaultPort: 4400,
  defaultAdminPort: 4401,
  adminSecretHeader: "x-pgliven-secret",
} as const;
