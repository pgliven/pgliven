# @pgliven/client

Zero-dependency multiplexed WebSocket client for [PGLiven](https://github.com/pgliven/pgliven) — works in browsers and Node.js.

## Install

```bash
pnpm add @pgliven/client
```

## Usage

```ts
import { createPGLivenClient } from "@pgliven/client";

const client = createPGLivenClient({ url: "https://live.yourdomain.com" });
const sub = client.subscribe<Task>(envelope);

sub.onData((rows) => {
  console.log("live rows:", rows);
});
```

For React apps, use [`@pgliven/react`](https://www.npmjs.com/package/@pgliven/react). See the [full documentation](https://github.com/pgliven/pgliven#readme).
