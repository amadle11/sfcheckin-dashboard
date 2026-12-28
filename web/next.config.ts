import type { NextConfig } from "next";

// Sent with every response: no framing (clickjacking), no MIME sniffing, HTTPS only,
// and no full URLs leaked to other sites.
const securityHeaders = [
  { key: "X-Frame-Options", value: "DENY" },
  { key: "Content-Security-Policy", value: "frame-ancestors 'none'" },
  { key: "X-Content-Type-Options", value: "nosniff" },
  { key: "Referrer-Policy", value: "strict-origin-when-cross-origin" },
  { key: "Strict-Transport-Security", value: "max-age=31536000; includeSubDomains" },
  { key: "Permissions-Policy", value: "camera=(), microphone=(), geolocation=()" },
  // Private staff tool: keep every page out of search engines.
  { key: "X-Robots-Tag", value: "noindex, nofollow" },
];

const nextConfig: NextConfig = {
  output: "standalone",
  poweredByHeader: false,
  serverExternalPackages: ["@google-cloud/bigquery", "@google-cloud/firestore"],
  async headers() {
    return [
      { source: "/:path*", headers: securityHeaders },
      // The font and the plate pictures: kept on the phone for a week so Home opens instantly.
      { source: "/:dir(fonts|steel)/:file*", headers: [{ key: "Cache-Control", value: "public, max-age=604800" }] },
    ];
  },
};

export default nextConfig;
