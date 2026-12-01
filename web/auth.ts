import NextAuth from "next-auth";
import type { Adapter, AdapterUser } from "next-auth/adapters";
import Google from "next-auth/providers/google";
import Nodemailer from "next-auth/providers/nodemailer";
import { isAllowedEmail } from "@/lib/access";
import { store } from "@/lib/store";
import { sendSignInLink } from "@/lib/signInEmail";

// Two ways in, both limited to the emails an admin added on the Admin page:
//  - Google, for anyone with a Google account
//  - a one-time sign-in link by email, for any other address (Yahoo, iCloud, Outlook...).
//    This needs a sending email (Settings page); without one the sign-in page only offers Google.

// Sessions are JWTs, so the adapter only has to keep the one-time link tokens. People live
// in our own users collection, so nothing else is stored here.
const asUser = (u: { email: string; name?: string | null }): AdapterUser => ({ id: u.email.toLowerCase(), email: u.email.toLowerCase(), name: u.name ?? null, emailVerified: null });
const adapter: Adapter = {
  async createVerificationToken(t) {
    await (await store()).createVerificationToken({ identifier: t.identifier, token: t.token, expires: t.expires.toISOString() });
    return t;
  },
  async useVerificationToken({ identifier, token }) {
    const t = await (await store()).useVerificationToken(identifier, token);
    return t ? { identifier: t.identifier, token: t.token, expires: new Date(t.expires) } : null;
  },
  getUserByEmail: async () => null,
  getUser: async () => null,
  getUserByAccount: async () => null,
  createUser: async (u) => asUser(u),
  updateUser: async (u) => asUser({ email: u.email ?? u.id, name: u.name }),
  linkAccount: async () => undefined,
};

export const { handlers, auth, signIn, signOut } = NextAuth({
  adapter,
  providers: [
    Google,
    Nodemailer({
      // The real sender comes from the Settings page when the link is sent; see lib/notify.ts.
      server: "smtp://localhost",
      maxAge: 60 * 60, // links work for an hour
      sendVerificationRequest: ({ identifier, url }) => sendSignInLink(identifier, url),
    }),
  ],
  pages: { signIn: "/signin", error: "/signin", verifyRequest: "/signin?sent=1" },
  session: { strategy: "jwt" },
  callbacks: {
    // Only people added on the Admin page (or listed in ADMIN_EMAILS) can sign in. For the
    // email link this runs before anything is sent, so strangers never get an email.
    async signIn({ user, profile, account }) {
      if (account?.provider === "google" && profile?.email_verified === false) return "/no-access";
      const email = (profile?.email ?? user?.email)?.toLowerCase();
      if (!email) return "/no-access";
      return (await isAllowedEmail(email)) ? true : `/no-access?email=${encodeURIComponent(email)}`;
    },
  },
});
