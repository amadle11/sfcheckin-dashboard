import { sendMail } from "./notify";

const esc = (s: string) => s.replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]!);

/** The one-time sign-in link, in Signature Fitness colors. */
export async function sendSignInLink(email: string, url: string) {
  await sendMail({
    to: [email],
    subject: "Your sign-in link",
    text: `Use this link to sign in to Signature Fitness. It works once, for the next hour.\n\n${url}\n\nIf you didn't ask for it, you can ignore this email.`,
    html: `<div style="font-family:Roboto,Helvetica,Arial,sans-serif;max-width:480px;margin:0 auto;padding:28px 24px;background:#fff;color:#111">
  <div style="border-top:6px solid #ED1B2F;padding-top:18px;font-weight:700;letter-spacing:.12em;font-size:13px">SIGNATURE FITNESS</div>
  <h1 style="font-size:22px;margin:18px 0 8px">Sign in</h1>
  <p style="color:#555;line-height:1.5;margin:0 0 22px">Tap the button to sign in. It works once, for the next hour.</p>
  <a href="${esc(url)}" style="display:inline-block;background:#ED1B2F;color:#fff;text-decoration:none;font-weight:700;padding:12px 22px;border-radius:6px;letter-spacing:.04em">SIGN IN</a>
  <p style="color:#8E8F90;font-size:12px;margin-top:26px">If you didn't ask for this, you can ignore it.</p>
</div>`,
  }, { throwOnError: true });
}
