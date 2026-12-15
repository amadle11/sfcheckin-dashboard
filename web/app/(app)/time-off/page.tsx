import { getAccess, requirePage } from "@/lib/access";
import ViewSwitch from "@/components/ViewSwitch";
import MonthCalendar, { type DayChip } from "@/components/MonthCalendar";
import {
  addDays, covers, fmtDay, fmtRange, isMine, loadTimeOff, monthLabel, monthWeeks, parseMonth, shiftMonth, today,
} from "@/lib/timeOff";
import { TIME_OFF_STATUS_LABEL } from "@/lib/types";
import { getSettings } from "@/lib/settings";
import { cancelRequest, requestTimeOff } from "./actions";
import { RequestForm, SubmitButton } from "@/components/FormBits";
import { StatusSteps } from "@/components/TimeOffBits";
import PageHero, { HeroStat } from "@/components/PageHero";

export const metadata = { title: "Floor Staff · Signature Fitness" };

// The staff calendar (was the "SF Time-Off Calendar" sheet). Approved time off shows with
// the person's first name and last initial, like the manager calendar (Natalia's ask, Dec 11);
// your own shows as yours. Requests still waiting are only shown to the person who asked.
const shortName = (name: string) => {
  const [a, b] = name.trim().split(/\s+/);
  return b ? `${a} ${b[0]}.` : a;
};
export default async function TimeOffPage({ searchParams }: { searchParams: Promise<{ month?: string; sent?: string; error?: string }> }) {
  const user = await requirePage("time-off");
  const sp = await searchParams;
  const month = parseMonth(sp.month);
  const now = today();
  const [{ requests }, settings, access] = await Promise.all([loadTimeOff(), getSettings(), getAccess()]);
  const manager = !!access?.can("time-off-manage");
  const types = settings.timeOff.types;
  const weeks = monthWeeks(month);

  const chips: Record<string, DayChip[]> = {};
  for (const day of weeks.flat()) {
    const list: DayChip[] = [];
    for (const r of requests) {
      if (!covers(r, day)) continue;
      if (isMine(user, r)) {
        if (r.status === "approved") list.push({ kind: "mine", label: `You: ${r.type}` });
        else if (r.status === "pending") list.push({ kind: "pending", label: "You: waiting", title: "Your request is waiting for approval" });
      } else if (r.status === "approved") {
        list.push({ kind: "out", label: shortName(r.staffName), title: `${r.staffName} is off ${fmtRange(r.start, r.end)}` });
      }
    }
    chips[day] = list;
  }

  const mine = requests.filter((r) => isMine(user, r) && r.status !== "cancelled");
  const upcoming = mine.filter((r) => r.end >= now).sort((a, b) => a.start.localeCompare(b.start));
  const past = mine.filter((r) => r.end < now).sort((a, b) => b.start.localeCompare(a.start)).slice(0, 8);
  const thisYear = now.slice(0, 4);
  const usedThisYear = mine.filter((r) => r.status === "approved" && r.start.startsWith(thisYear)).reduce((n, r) => n + r.days, 0);

  const nextOff = upcoming.find((r) => r.status === "approved");
  const waitingMine = upcoming.filter((r) => r.status === "pending").length;
  const sent = sp.sent ? mine.find((r) => r.id === sp.sent) : undefined;
  const reqRow = (r: (typeof mine)[number], showCancel: boolean) => (
    <li key={r.id} className={`my-req ${r.status}${r.id === sp.sent ? " just-sent" : ""}`}>
      <div className="my-req-main">
        <div className="req-when">{fmtRange(r.start, r.end)}</div>
        <div className="small muted">{r.type} · {r.days} day{r.days === 1 ? "" : "s"}</div>
        <StatusSteps req={r} />
        {r.decisionNote && <div className="decision-quote">&ldquo;{r.decisionNote}&rdquo;{r.decidedBy && <span> — {r.decidedBy.split(" ")[0]}</span>}</div>}
      </div>
      <div className="my-req-side">
        <span className={`pill ${r.status}`}>{TIME_OFF_STATUS_LABEL[r.status]}</span>
        {showCancel && r.status === "pending" && (
          <form action={cancelRequest}>
            <input type="hidden" name="id" value={r.id} />
            <SubmitButton className="btn small" pending="Cancelling…">Cancel request</SubmitButton>
          </form>
        )}
      </div>
    </li>
  );

  return (
    <>
      <PageHero
        eyebrow={<><span className="live-dot" aria-hidden />Request days off and see who&apos;s off</>}
        title="Floor Staff"
        actions={manager ? <ViewSwitch items={[
          { href: `/time-off/manage?month=${month}`, label: "Manage", active: false },
          { href: `/time-off?month=${month}`, label: "Staff view", active: true },
        ]} /> : undefined}
      >
        <div className="hstats">
          <HeroStat label="Your next day off" value={nextOff ? fmtDay(nextOff.start, { month: "short", day: "numeric" }) : "None"}
            foot={<span className="hs-note">{nextOff ? `${nextOff.type} · ${nextOff.days} day${nextOff.days === 1 ? "" : "s"}` : "Nothing approved coming up"}</span>} />
          <HeroStat label="Waiting for approval" value={waitingMine} href={waitingMine ? "#your-requests" : undefined}
            foot={<span className="hs-note">{waitingMine ? "A manager will decide soon" : "Nothing waiting"}</span>} />
          <HeroStat label={`Days off in ${thisYear}`} value={usedThisYear} foot={<span className="hs-note">Approved</span>} />
        </div>
      </PageHero>

      {sp.error && <div className="notice" role="alert">{sp.error}</div>}
      {sp.sent && (
        <div className="confirm-banner" role="status">
          <span className="cb-icon" aria-hidden><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round"><path d="m5 12.5 4.5 4.5L19 7.5" /></svg></span>
          <div>
            <b>Request sent{sent ? `: ${fmtRange(sent.start, sent.end)}` : ""}</b>
            <span>It&apos;s waiting for approval. You&apos;ll get an email when it&apos;s decided.</span>
          </div>
        </div>
      )}

      <div className="to-layout">
        <div className={`to-side${sent ? " sent-first" : ""}`}>
          <section className="card">
            <h2>Request time off</h2>
            <RequestForm action={requestTimeOff} types={types} min={addDays(now, -settings.timeOff.backdateDays)} start={addDays(now, 1)} />
          </section>

          <section className="card my-card" id="your-requests">
            <div className="card-head">
              <h2>Your requests</h2>
              <span className="head-stat"><b>{usedThisYear}</b> day{usedThisYear === 1 ? "" : "s"} off in {thisYear}</span>
            </div>
            {upcoming.length === 0 ? (
              <div className="empty-calm">
                <b>Nothing coming up</b>
                <span>Requests you send show here with their status.</span>
              </div>
            ) : (
              <ul className="my-reqs">{upcoming.map((r) => reqRow(r, true))}</ul>
            )}
            {past.length > 0 && (
              <details className="past">
                <summary className="small">Earlier ({past.length})</summary>
                <ul className="my-reqs">{past.map((r) => reqRow(r, false))}</ul>
              </details>
            )}
          </section>
        </div>

        <section className="card cal-card" aria-label="Who's off">
          <MonthCalendar
            key={month}
            month={month}
            label={monthLabel(month)}
            weeks={weeks}
            today={now}
            chips={chips}
            prevHref={`?month=${shiftMonth(month, -1)}`}
            nextHref={`?month=${shiftMonth(month, 1)}`}
            todayHref="?"
          />
          <div className="legend">
            <span><i className="chip out" /> Off</span>
            <span><i className="chip mine" /> You, approved</span>
            <span><i className="chip pending" /> You, waiting</span>
          </div>
        </section>
      </div>
    </>
  );
}
