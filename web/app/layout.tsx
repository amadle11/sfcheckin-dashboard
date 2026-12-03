import type { Metadata, Viewport } from "next";
import Motion from "@/components/Motion";
import "./globals.css";

export const metadata: Metadata = {
  title: "Signature Fitness",
  description: "Signature Fitness reporting and operations",
  icons: { icon: "/sfLogo.png", apple: "/sfLogo.png" },
  appleWebApp: { capable: true, title: "Sig Fit", statusBarStyle: "default" },
};

export const viewport: Viewport = {
  width: "device-width",
  initialScale: 1,
  viewportFit: "cover",
  themeColor: "#f4f4f5",
};

// Hides the page body for a moment so the entrance animation starts from nothing instead of
// flashing. Skipped for reduced motion, and lifted after 1.2s whatever happens, so a slow or
// blocked script never leaves the page blank.
const PRE = `(function(){try{if(matchMedia('(prefers-reduced-motion: reduce)').matches)return;var d=document.documentElement;d.classList.add('pre');setTimeout(function(){d.classList.remove('pre')},1200)}catch(e){}})();`;

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en" suppressHydrationWarning>
      <head>
        <script dangerouslySetInnerHTML={{ __html: PRE }} />
        <link rel="preconnect" href="https://fonts.googleapis.com" />
        <link rel="preconnect" href="https://fonts.gstatic.com" crossOrigin="" />
        {/* Roboto (the style guide's web stand-in for Trade Gothic) for text; Barlow Condensed for
            numbers and page titles, standing in for Trade Gothic Bold Condensed. */}
        {/* eslint-disable-next-line @next/next/no-page-custom-font */}
        <link href="https://fonts.googleapis.com/css2?family=Barlow+Condensed:wght@500;600;700&family=Roboto:wght@400..700&display=swap" rel="stylesheet" />
      </head>
      <body>
        {children}
        <Motion />
      </body>
    </html>
  );
}
