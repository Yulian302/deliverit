import type { NextConfig } from "next";

// The Gateway's base URL, for the rewrite below. Read when `next dev` or
// `next build` starts, so in Docker it is a build argument.
const gatewayURL = process.env.GATEWAY_URL ?? "http://localhost:8080";

const nextConfig: NextConfig = {
  // A self-contained server in .next/standalone: the Docker image copies
  // only that, without node_modules.
  output: "standalone",
  // The browser calls /v1/... on the web app's own origin and Next forwards
  // it to the Gateway, so the Gateway needs no CORS. (The WebSocket can't be
  // forwarded this way: it goes straight to the Gateway.)
  async rewrites() {
    return [{ source: "/v1/:path*", destination: `${gatewayURL}/v1/:path*` }];
  },
};

export default nextConfig;
