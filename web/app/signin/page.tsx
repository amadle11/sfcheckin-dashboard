import { redirect } from "next/navigation";
import { signIn } from "@/auth";
import { mailEnabled } from "@/lib/notify";
import { getCurrentUser } from "@/lib/access";
import { isDev } from "@/lib/env";

export const metadata = { title: "Sign in · Signature Fitness" };

export default async function SignInPage({ searchParams }: { searchParams: Promise<{ error?: string; sent?: string }> }) {
  if (await getCurrentUser()) redirect("/");
  const { error, sent } = await searchParams;
  const withEmail = await mailEnabled();
  return (
    <div className="center-page signin-bg">
      <div className="signin-plate" aria-hidden><img src="/steel/plate-front.webp" alt="" /></div>
      <div className="signin-card">
        <img src="/sfLogo-dark.png" alt="Signature Fitness" />
        {isDev() && <span className="env-pill">Dev copy</span>}
        {sent ? (
          <>
            <h1>Check your email</h1>
            <p className="muted">We sent you a sign-in link. It works once, for the next hour. You can close this tab.</p>
          </>
        ) : (
          <>
            <h1>Sign in</h1>
            <p className="muted">Use the email your manager set up for you.</p>
            {error && <p className="notice">Sign-in didn&apos;t work. Try again, or ask a manager to check your access.</p>}
            <form
              action={async () => {
                "use server";
                await signIn("google", { redirectTo: "/" });
              }}
            >
              <button className="btn primary wide" type="submit">Continue with Google</button>
            </form>
            {withEmail && (
              <>
                <div className="or"><span>or</span></div>
                <form
                  action={async (form: FormData) => {
                    "use server";
                    await signIn("nodemailer", { email: String(form.get("email") ?? "").trim(), redirectTo: "/" });
                  }}
                >
                  <input name="email" type="email" required placeholder="you@example.com" aria-label="Email" />
                  <button className="btn wide" type="submit" style={{ marginTop: 8 }}>Email me a sign-in link</button>
                </form>
              </>
            )}
          </>
        )}
      </div>
    </div>
  );
}
