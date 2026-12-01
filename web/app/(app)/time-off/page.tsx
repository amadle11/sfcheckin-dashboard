import { getAccess, requirePage } from "@/lib/access";
import ViewSwitch from "@/components/ViewSwitch";
import MonthCalendar, { type DayChip } from "@/components/MonthCalendar";
import {
  addDays, covers, fmtDay, fmtRange, isMine, loadTimeOff, monthLabel, monthWeeks, parseMonth, shiftMonth, today,
} from "@/lib/timeOff";
import { TIME_OFF_STATUS_LABEL } from "@/lib/types";
import { getSettings } from "@/lib/settings";
import { cancelRequest, requestTimeOff } from "./actions";

export const metadata = { title: "Time Off · Signature Fitness" };

// The staff calendar (was the "SF Time-Off Calendar" sheet). Other people's time off shows
// as "Not available" with no names; your own shows as yours.
export default async function TimeOffPage({ searchParams }: { searchParams: Promise<{ month?: string; sent?: string; error?: string }> }) {
  const user = await requirePage("time-off");
  const sp = await searchParams;
  const month = parseMonth(sp.month);
  const now = today();
  const [{ requests, holidays }, settings, access] = await Promise.all([loadTimeOff(), getSettings(), getAccess()]);
  const manager = !!access?.can("time-off-manage");
  const types = settings.timeOff.types;
  const weeks = monthWeeks(month);

  const chips: Record<string, DayChip[]> = {};
  for (const day of weeks.flat()) {
    const list: DayChip[] = [];
    for (const h of holidays) if (h.date === day) list.push({ kind: "holiday", label: h.name });
    for (const r of requests) {
      if (!covers(r, day)) continue;
      if (isMine(user, r)) {
        if (r.status === "approved") list.push({ kind: "mine", label: `You · ${r.type}` });
        else if (r.status === "pending") list.push({ kind: "pending", label: "You · waiting", title: "Your request is waiting for approval" });
      } else if (r.status === "approved") {
        list.push({ kind: "out", label: "Not available" });
      }
    }
    chips[day] = list;
  }

  const mine = requests.filter((r) => isMine(user, r) && r.status !== "cancelled");
  const upcoming = mine.filter((r) => r.end >= now).sort((a, b) => a.start.localeCompare(b.start));
  const past = mine.filter((r) => r.end < now).sort((a, b) => b.start.localeCompare(a.start)).slice(0, 8);
  const thisYear = now.slice(0, 4);
  const usedThisYear = mine.filter((r) => r.status === "approved" && r.start.startsWith(thisYear)).reduce((n, r) => n + r.days, 0);
  const nextHoliday = holidays.find((h) => h.date >= now);

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Time Off</h1>
          <div className="muted">{manager ? "External · what staff see" : "Not available = someone is already off"}</div>
        </div>
        {manager && (
          <ViewSwitch items={[
            { href: `/time-off/manage?month=${month}`, label: "Internal", active: false },
            { href: `/time-off?month=${month}`, label: "External", active: true },
          ]} />
        )}
      </div>

      {sp.error && <div className="notice">{sp.error}</div>}
      {sp.sent && <div className="notice good">Request sent. You&apos;ll get an email when it&apos;s decided.</div>}

      <div className="to-layout">
        <div className="card cal-card">
          <MonthCalendar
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
            <span><i className="chip out" /> Not available</span>
            <span><i className="chip mine" /> Your time off</span>
            <span><i className="chip pending" /> Your request, waiting</span>
            <span><i className="chip holiday" /> Holiday</span>
          </div>
        </div>

        <div className="to-side">
          <div className="card">
            <h2>Request time off</h2>
            <form action={requestTimeOff}>
              <div className="form-grid two">
                <div className="field">
                  <label htmlFor="start">First day off</label>
                  <input id="start" name="start" type="date" required min={addDays(now, -settings.timeOff.backdateDays)} defaultValue={addDays(now, 1)} />
                </div>
                <div className="field">
                  <label htmlFor="end">Last day off</label>
                  <input id="end" name="end" type="date" min={addDays(now, -settings.timeOff.backdateDays)} defaultValue={addDays(now, 1)} />
                </div>
              </div>
              <div className="field">
                <label>Type</label>
                <div className="seg">
                  {types.map((t, i) => (
                    <label key={t}><input type="radio" name="type" value={t} defaultChecked={i === 0} /><span>{t}</span></label>
                  ))}
                </div>
              </div>
              <div className="field">
                <label htmlFor="note">Note for your manager <span className="muted">(optional)</span></label>
                <textarea id="note" name="note" placeholder="e.g. Covering with Sandra" style={{ minHeight: 60 }} />
              </div>
              <button className="btn primary wide" type="submit">Send request</button>
            </form>
          </div>

          <div className="card">
            <div className="row" style={{ justifyContent: "space-between", alignItems: "baseline" }}>
              <h2>Your time off</h2>
              <span className="small muted">{usedThisYear} day{usedThisYear === 1 ? "" : "s"} approved in {thisYear}</span>
            </div>
            {upcoming.length === 0 && <div className="empty">Nothing coming up.</div>}
            {upcoming.map((r) => (
              <div key={r.id} className="req-row">
                <div>
                  <div className="req-when">{fmtRange(r.start, r.end)}</div>
                  <div className="small muted">{r.type} · {r.days} day{r.days === 1 ? "" : "s"}</div>
                </div>
                <div className="row" style={{ gap: 6 }}>
                  <span className={`pill ${r.status}`}>{TIME_OFF_STATUS_LABEL[r.status]}</span>
                  {r.status === "pending" && (
                    <form action={cancelRequest}>
                      <input type="hidden" name="id" value={r.id} />
                      <button className="btn ghost small" type="submit">Cancel</button>
                    </form>
                  )}
                </div>
              </div>
            ))}
            {past.length > 0 && (
              <details className="past">
                <summary className="small">Earlier</summary>
                {past.map((r) => (
                  <div key={r.id} className="req-row">
                    <div>
                      <div className="req-when">{fmtRange(r.start, r.end)}</div>
                      <div className="small muted">{r.type} · {r.days} day{r.days === 1 ? "" : "s"}</div>
                    </div>
                    <span className={`pill ${r.status}`}>{TIME_OFF_STATUS_LABEL[r.status]}</span>
                  </div>
                ))}
              </details>
            )}
          </div>

          {nextHoliday && (
            <div className="card next-holiday">
              <div className="label">Next holiday</div>
              <div className="nh-name">{nextHoliday.name}</div>
              <div className="muted">{fmtDay(nextHoliday.date, { weekday: "long", month: "long", day: "numeric" })}</div>
            </div>
          )}
        </div>
      </div>
    </>
  );
}
