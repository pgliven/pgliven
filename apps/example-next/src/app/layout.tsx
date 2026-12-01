import { PGLivenProvider } from "@pgliven/react";
import type { Metadata } from "next";
import type { ReactNode } from "react";

import "./globals.css";

export const metadata: Metadata = {
  title: "PGLiven — Pure Postgres Live Dashboard",
  description: "Multi-org Next.js App Router + Drizzle live query demo powered by PGLiven",
};

const PGLIVEN_WS_URL = process.env.NEXT_PUBLIC_PGLIVEN_URL ?? "ws://127.0.0.1:4400";

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body>
        <PGLivenProvider url={PGLIVEN_WS_URL} renewUrl="/api/pgliven/renew">
          {children}
        </PGLivenProvider>
      </body>
    </html>
  );
}
