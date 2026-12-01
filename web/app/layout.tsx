import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "Signature Fitness",
  description: "Signature Fitness reporting and projects",
  icons: { icon: "/sfLogo.png" },
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <head>
        <link rel="preconnect" href="https://fonts.googleapis.com" />
        <link rel="preconnect" href="https://fonts.gstatic.com" crossOrigin="" />
        {/* Roboto and News Cycle are the style guide's web stand-ins for Trade Gothic. */}
        {/* eslint-disable-next-line @next/next/no-page-custom-font */}
        <link href="https://fonts.googleapis.com/css2?family=News+Cycle:wght@400;700&family=Roboto:wght@400;500;700&display=swap" rel="stylesheet" />
      </head>
      <body>{children}</body>
    </html>
  );
}
