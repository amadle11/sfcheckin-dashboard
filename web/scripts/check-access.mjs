// Fails the build if a page, server action or API route doesn't check access on the server.
// The menu only hides links; this is what keeps people out of pages they weren't given.
//
//  - every page under app/(app) calls requirePage(...) or getAccess() (and then checks can())
//  - every exported function in a "use server" file calls requirePage(...)
//  - every API route checks a session or a key, except Auth.js's own handler
import { readFileSync, readdirSync, statSync } from "fs";
import { join, relative } from "path";

const root = new URL("..", import.meta.url).pathname;
const files = [];
const walk = (dir) => {
  for (const f of readdirSync(dir)) {
    const p = join(dir, f);
    if (statSync(p).isDirectory()) walk(p);
    else if (/\.(ts|tsx)$/.test(f)) files.push(p);
  }
};
walk(join(root, "app"));

const problems = [];
const rel = (p) => relative(root, p);

for (const file of files) {
  const src = readFileSync(file, "utf8");
  const name = rel(file);

  if (name.startsWith("app/(app)/") && name.endsWith("page.tsx")) {
    const guarded = /\brequirePage\(/.test(src) || (/\bgetAccess\(\)/.test(src) && /\.can\(|can\(/.test(src));
    if (!guarded) problems.push(`${name}: page doesn't call requirePage() or getAccess() + can()`);
  }

  if (/^\s*["']use server["'];?/m.test(src.split("\n").slice(0, 3).join("\n"))) {
    // Local helpers that do the check themselves (e.g. loadEditable) count as a check.
    const chunks = src.split(/(?=^(?:export )?async function )/m);
    const guards = ["requirePage"];
    for (const c of chunks) {
      const local = c.match(/^async function (\w+)/)?.[1];
      if (local && /\brequirePage\(/.test(c)) guards.push(local);
    }
    const guardRe = new RegExp(`\\b(${guards.join("|")})\\(`);
    for (const part of chunks.filter((c) => c.startsWith("export async function "))) {
      const fn = part.match(/^export async function (\w+)/)?.[1];
      if (!guardRe.test(part)) problems.push(`${name}: server action ${fn}() doesn't call requirePage()`);
    }
  }

  if (name.startsWith("app/api/") && name.endsWith("route.ts")) {
    if (name.startsWith("app/api/auth/")) continue;
    if (!/\brequirePage\(|timingSafeEqual\(/.test(src)) problems.push(`${name}: API route has no session or key check`);
  }
}

if (problems.length) {
  console.error("Access check failed:\n" + problems.map((p) => "  - " + p).join("\n"));
  process.exit(1);
}
console.log(`Access check passed (${files.length} files).`);
