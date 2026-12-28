import type { Metadata, Viewport } from "next";
import { Suspense } from "react";
import TabFeedback from "@/components/TabFeedback";
import Motion from "@/components/Motion";
import "./globals.css";

export const metadata: Metadata = {
  title: "Signature Fitness",
  description: "Signature Fitness reporting and operations",
  icons: { icon: "/sfLogo.png", apple: "/sfLogo.png" },
  appleWebApp: { capable: true, title: "Sig Fit", statusBarStyle: "black" },
};

export const viewport: Viewport = {
  width: "device-width",
  initialScale: 1,
  viewportFit: "cover",
  themeColor: "#0a0b0d",
  colorScheme: "dark",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en" suppressHydrationWarning>
      <head>
        <link rel="preload" href="/fonts/MonaSans-latin.woff2" as="font" type="font/woff2" crossOrigin="" />
      </head>
      <body>
        {children}
        <Motion />
        <Suspense><TabFeedback /></Suspense>
      </body>
    </html>
  );
}
