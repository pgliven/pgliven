# PGLiven Licensing

PGLiven uses a split Fair Source + MIT license model:

| Directory | License | Summary |
| --- | --- | --- |
| [`server/`](./server/LICENSE) | **FSL-1.1-ALv2** | Free to read, modify, and self-host — including for your own commercial applications. Cannot be offered as a competing commercial product or managed service. Automatically converts to **Apache-2.0** two years after each release. |
| [`packages/*`](./packages/LICENSE), [`apps/*`](./packages/LICENSE), and root tooling (`test-vectors/`, `docker-compose.yml`, docs) | **MIT** | Permissive open source for all client & server SDKs (`@pgliven/core`, `@pgliven/pg`, `@pgliven/drizzle`, `@pgliven/client`, `@pgliven/react`, `pgliven` CLI launcher) and example apps. |

> Note: The MIT-licensed `pgliven` npm CLI launcher downloads and executes the prebuilt PGLiven server binary, which is licensed under **FSL-1.1-ALv2**.

See [`server/LICENSE`](./server/LICENSE) for the full Functional Source License text and [`packages/LICENSE`](./packages/LICENSE) for the full MIT License text.
