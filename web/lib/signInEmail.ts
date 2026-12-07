import { sendMail } from "./notify";

const esc = (s: string) => s.replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]!);

/** Branded email shell: red top rule, wordmark, heading, text, one button. */
function branded(heading: string, lines: string[], button: { label: string; url: string } | null, footer: string) {
  return `<div style="font-family:Roboto,Helvetica,Arial,sans-serif;max-width:480px;margin:0 auto;padding:28px 24px;background:#fff;color:#111">
  <div style="border-top:6px solid #ED1B2F;padding-top:18px;font-weight:700;letter-spacing:.12em;font-size:13px">SIGNATURE FITNESS</div>
  <h1 style="font-size:22px;margin:18px 0 8px">${esc(heading)}</h1>
  ${lines.map((l) => `<p style="color:#555;line-height:1.5;margin:0 0 14px">${l}</p>`).join("\n  ")}
  ${button ? `<a href="${esc(button.url)}" style="display:inline-block;margin-top:8px;background:#ED1B2F;color:#fff;text-decoration:none;font-weight:700;padding:12px 22px;border-radius:6px;letter-spacing:.04em">${esc(button.label)}</a>` : ""}
  <p style="color:#8E8F90;font-size:12px;margin-top:26px">${footer}</p>
</div>`;
}

/** The one-time sign-in link, in Signature Fitness colors. */
export async function sendSignInLink(email: string, url: string) {
  await sendMail({
    to: [email],
    subject: "Your sign-in link",
    text: `Use this link to sign in to Signature Fitness. It works once, for the next hour.\n\n${url}\n\nIf you didn't ask for it, you can ignore this email.`,
    html: branded("Sign in", ["Tap the button to sign in. It works once, for the next hour."], { label: "SIGN IN", url }, "If you didn't ask for this, you can ignore it."),
  }, { throwOnError: true, devPassThrough: true });
}

/**
 * The welcome email when someone is given access. Staff who can only see Time Off get
 * wording about requesting days off; everyone else gets a general one.
 * Returns true if it went out.
 */
export async function sendInvite(opts: { email: string; firstName: string; invitedBy: string; timeOffOnly: boolean }): Promise<boolean> {
  const base = (process.env.APP_URL || process.env.AUTH_URL || "").replace(/\/$/, "");
  const url = base ? `${base}/signin` : "";
  const what = opts.timeOffOnly
    ? "You can now request time off online. Pick your days, send the request, and you'll get an email when a manager approves it. The calendar also shows which days are already taken."
    : `${opts.invitedBy} gave you access to the Signature Fitness app.`;
  const how = `Sign in with this email address (${opts.email}). Use Continue with Google if it's a Gmail, or ask for a one-time sign-in link for any other email.`;
  return sendMail({
    to: [opts.email],
    subject: opts.timeOffOnly ? "Request your time off online" : "You have access to the Signature Fitness app",
    text: `Hi ${opts.firstName},\n\n${what}\n\n${url ? `Sign in: ${url}\n\n` : ""}${how}\n\nTip: save the page to your phone's home screen so it's one tap away.`,
    html: branded(
      `Hi ${opts.firstName}`,
      [esc(what), esc(how)],
      url ? { label: opts.timeOffOnly ? "REQUEST TIME OFF" : "SIGN IN", url } : null,
      "Tip: save the page to your phone's home screen so it's one tap away.",
    ),
  });
}
