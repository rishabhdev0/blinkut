import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  output: "standalone",
  images: {
    unoptimized: true,
  },
  async rewrites() {
    const gateway = process.env.INTERNAL_GATEWAY_URL || "http://traefik:8080";
    return [
      {
        source: "/api/:path*",
        destination: `${gateway}/api/:path*`,
      },
      {
        source: "/docs/:path*",
        destination: `${gateway}/docs/:path*`,
      },
      {
        source: "/docs",
        destination: `${gateway}/docs`,
      },
    ];
  },
};

export default nextConfig;
