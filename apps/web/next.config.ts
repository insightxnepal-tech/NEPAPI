import type { NextConfig } from "next";

const apiOrigin = (process.env.API_INTERNAL_URL || "http://127.0.0.1:8000").replace(/\/$/, "");

const nextConfig: NextConfig = {
  output: "standalone",
  async rewrites() {
    return [{ source: "/api/terminal/:path*", destination: `${apiOrigin}/terminal/:path*` }];
  },
};

export default nextConfig;
