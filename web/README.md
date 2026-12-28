# Signature Fitness app (web)

One app for Signature Fitness, in these sections:

| Section | Pages |
|---|---|
| Home | **Overview** (executive summary across every area the person can open), **Projects** (major initiatives anyone with access can add) |
| Check-ins | **Check-ins**: overview for any dates, year over year, ghost members, member lookup. Replaces the Streamlit dashboard (`SFCheckIn/app.py`) and uses the same BigQuery data and the same rules |
| Reports | **Athletics** |
| Operations | **Time Off**: Internal (names, approvals, totals) and External (what staff see) |
| Admin | **People** (who can sign in and which pages they see), **Settings** |

Members, Billing, Group Fitness, PT, Sales and Juice Bar are built or stubbed but switched
off under **Settings › Modules**, and listed on a small **Coming soon** page instead of the menu. Off means hidden from the menu and a 404 for everyone;
the code stays.

- **Stack:** Next.js (App Router) on Cloud Run, sign-in with Google or a one-time email
  link (Auth.js), Firestore for people, projects and time off, BigQuery
  (`sigfit.checkInData`) for reporting.
- **Look:** Signature Fitness style guide: red `#ED1B2F`, black, silver `#8E8F90`;
  Roboto for text and News Cycle for headings (the guide's web stand-ins for Trade Gothic).
- **Deploying:** see [DEPLOY.md](DEPLOY.md).

## Run it locally

```bash
cd web
npm install
cp .env.example .env.local   # then set STORE=file and DEV_LOGIN_EMAIL=you@example.com
npm run dev
```

With `DEV_LOGIN_EMAIL` set (development only), the app skips Google sign-in and treats
you as that person; list the same email in `ADMIN_EMAILS` to be an admin. Projects and
people are saved to `.data/store.json`. The Check-ins page needs BigQuery credentials
(`GCP_SERVICE_ACCOUNT_JSON` or `GOOGLE_APPLICATION_CREDENTIALS`); without them it shows a
"can't load" card and the rest of the app still works.

## Access

Access is per page. On **People** an admin adds someone by email, picks a role, and ticks
the pages they can open. The role only pre-fills the boxes:

| Role | Starts with |
|---|---|
| Staff | Time Off · External only |
| Manager | Overview, Open Projects, Athletics, Time Off · Internal + External |
| Executive | Overview, Open Projects, Check-ins, Athletics, Time Off · Internal + External |
| Admin | Everything, plus People and Settings |

Whoever has Time Off · Internal also gets External. Only people on the People page (or in
`ADMIN_EMAILS`) can sign in. Records saved before per-page access keep exactly what they
had until an admin saves them again.

**Enforced on the server.** Every page and server action calls `requirePage(key)`
(`lib/access.ts`): signed out goes to sign-in, a page someone wasn't given (or a module
that's off) is a 404. `npm run build` runs `npm run check:access` first, which fails if any
page, server action or API route skips that check. The menu only mirrors it.

### Settings (admins)

Things that used to live in code or server config are changed on **Settings**: which modules are on, the
Gmail the app sends from (with a Google app password, stored write-only), the kinds of
time off, the longest request, how far back staff can log days, which time-off emails go
out, and a quick way to add another admin. `SMTP_URL` still works as a fallback.

### Signing in

- **Google** works for any Google account.
- **Email me a sign-in link** works for any other address (Yahoo, iCloud, Outlook...). It
  appears once a sending email is set on Settings, since the app has to send it. Links work once,
  for an hour, and are only sent to emails on the People page.

## Time Off

Replaces the **SF Time-Off Calendar** and **INTERNAL SF Floor Staff Time-Off** sheets and
the time-off Google Form. The app is now the source of record.

- **Time Off** (everyone): a month calendar where other people's days off show as
  *Not available* with no names, plus holidays and your own requests. Staff request time
  off here and get an email when it's approved or not.
- **Time Off (Internal)** (admins, executives, and anyone ticked for it): the same calendar
  with names, requests waiting for approval (with who else is out then), upcoming time
  off, totals per person by year, the floor staff roster and holidays. Managers get an
  email for each new request.
- **One-time import:** Admins upload `time-off-import.json` on Time Off (Internal) → Import.
  That file holds staff names, emails and phone numbers, so it lives in the project
  folder and is **never committed** to this public repo. Running it again replaces only
  the imported rows.

## Projects & Tasks

- **Project** = major work; when it's marked Done it moves to the Completed menu.
  **Task** = smaller work, optionally part of a project.
- Priority P1 (now), P2 (next), P3 (later); owners order their own list with the arrows.
- **My work** shows your items, **Team** shows everyone's grouped by person.
- **Private** items are visible only to their owners and admins.
- **Watch** a project to get an email on each update or status change (needs `SMTP_URL`).
- Owners are matched by the person's name on the People page, so use the same first name.
