import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  transpilePackages: ["@pgliven/core", "@pgliven/client", "@pgliven/react"],
  serverExternalPackages: ["pg"],
};

export default nextConfig;
