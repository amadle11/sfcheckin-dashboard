# Deploying Sig Fit Reporting

## Dev and live: two links

There are two copies of the app:

| | Live | Dev |
|---|---|---|
| Who uses it | Staff, managers, Pablo | Only you, to try changes |
| Cloud Run service | `sigfit-reporting` | `sigfit-reporting-dev` |
| Data (Firestore) | `(default)` database | `sigfit-dev` database (starts empty) |
| BigQuery check-ins | reads and imports | reads only |
| Emails | go to the real people | every email goes to the admin you name, marked `[DEV]` |
| Scheduled jobs | Athletics check, check-in import, time-off report | none |
| Deployed with | `bash web/cloud-setup.sh` (from `main`) | `bash web/deploy-dev.sh <branch>` |
| Cost | about $10/month (kept warm) | pennies; sleeps when unused (first open takes a few seconds) |

The dev copy shows an amber **DEV** pill in the top bar and on the sign-in page.

How a change goes live:

1. Claude puts the change on a branch and opens a pull request.
2. In Cloud Shell: `bash web/deploy-dev.sh <branch>`, then try it on the dev link.
3. Happy with it? Merge the pull request into `main`.
4. In Cloud Shell: `git checkout -f main && git pull origin main && bash web/cloud-setup.sh`.

`cloud-setup.sh` stops and asks you to type `LIVE` if you aren't on `main`.

Dev starts with no data. To try things with real staff and time off, copy the live data in
(live is only read; dev's copy is replaced): `bash web/deploy-dev.sh --copy-live`.

The first dev deploy prints two lines to add to the Google sign-in client, so sign-in
works on the dev link. That's a one-time step.

The app runs on **Cloud Run** in the existing `sigfit` Google Cloud project, next to the
BigQuery check-in data. People and projects are stored in **Firestore** in the same
project. Sign-in is **Google**.

## Quick way: one script

Open the repo in Cloud Shell, then run the setup script. It does steps 1–5 below, asks for
the admin email, and walks you through creating the Google sign-in client:

```bash
bash web/cloud-setup.sh
```

Re-running it later redeploys the latest code.

## Step by step

Run these once, in [Cloud Shell](https://shell.cloud.google.com) (already signed in as
the project owner). Replace `you@gmail.com` with the admin's Google account.

## 1. Turn on the services

```bash
gcloud config set project sigfit
gcloud services enable run.googleapis.com cloudbuild.googleapis.com \
  artifactregistry.googleapis.com firestore.googleapis.com
gcloud firestore databases create --location=nam5 --type=firestore-native
```

## 2. A service account for the app

```bash
gcloud iam service-accounts create sigfit-reporting --display-name="Sig Fit Reporting app"
SA=sigfit-reporting@sigfit.iam.gserviceaccount.com
gcloud projects add-iam-policy-binding sigfit --member=serviceAccount:$SA --role=roles/bigquery.jobUser
gcloud projects add-iam-policy-binding sigfit --member=serviceAccount:$SA --role=roles/bigquery.dataViewer
gcloud projects add-iam-policy-binding sigfit --member=serviceAccount:$SA --role=roles/datastore.user
```

## 3. Google sign-in

1. In the console, open **Google Auth Platform → Branding** and fill in the app name
   ("Sig Fit Reporting") and support email. Under **Audience**, pick **External** and
   publish the app (only people you add on the People page can get in anyway).
2. Open **Clients → Create client → Web application**. Leave the redirect URI empty for
   now and copy the **Client ID** and **Client secret**.

## 4. Deploy

From the repo root in Cloud Shell (`git clone https://github.com/amadle11/sfcheckin-dashboard && cd sfcheckin-dashboard`):

```bash
printf '%s' "$(openssl rand -base64 32)" | gcloud secrets create auth-secret --data-file=-
printf '%s' 'PASTE_CLIENT_SECRET' | gcloud secrets create google-client-secret --data-file=-
for s in auth-secret google-client-secret; do
  gcloud secrets add-iam-policy-binding $s --member=serviceAccount:$SA --role=roles/secretmanager.secretAccessor
done

gcloud run deploy sigfit-reporting --source web --region us-east1 \
  --service-account $SA --allow-unauthenticated \
  --set-env-vars "STORE=firestore,BQ_PROJECT=sigfit,AUTH_TRUST_HOST=true,ADMIN_EMAILS=you@gmail.com,AUTH_GOOGLE_ID=PASTE_CLIENT_ID" \
  --set-secrets "AUTH_SECRET=auth-secret:latest,AUTH_GOOGLE_SECRET=google-client-secret:latest"
```

`--allow-unauthenticated` only lets the sign-in page load; every page checks the
person's Google account against the Admin list.

The deploy prints the app's URL, e.g. `https://sigfit-reporting-xxxxx.us-east1.run.app`.

## 5. Finish sign-in

Back in **Clients**, edit the web client and add:

- Authorized JavaScript origin: the app URL
- Authorized redirect URI: `<app URL>/api/auth/callback/google`

Then set `APP_URL` so watcher emails link to the right place:

```bash
gcloud run services update sigfit-reporting --region us-east1 --update-env-vars APP_URL=<app URL>
```

Open the URL, sign in, and add people on the **Admin** page.

## Email (needed for floor staff sign-in)

Email turns on three things: the **Email me a sign-in link** button (for staff whose email
isn't a Google account), time-off emails (new requests to managers, decisions to staff),
and project watcher emails. To turn it on,
create a Gmail [app password](https://myaccount.google.com/apppasswords) for the sending
account and set:

```bash
printf '%s' 'smtps://sender@gmail.com:APP_PASSWORD@smtp.gmail.com:465' | gcloud secrets create smtp-url --data-file=-
gcloud secrets add-iam-policy-binding smtp-url --member=serviceAccount:$SA --role=roles/secretmanager.secretAccessor
gcloud run services update sigfit-reporting --region us-east1 \
  --update-secrets SMTP_URL=smtp-url:latest --update-env-vars "MAIL_FROM=Signature Fitness <sender@gmail.com>"
```

Without it, only Google sign-in is offered and emails are skipped; everything else works.

## Updating

Re-run the `gcloud run deploy` command from step 4 after merging changes.

## Athletics new-member emails

The Athletics page needs no setup beyond picking the memberships on **Settings › Athletics
members**. For the morning new-member emails:

1. On **Settings › Athletics members**, add the people to email and tick **Send new-member emails**.
2. On **Settings › Scheduled jobs**, click **Make a key**.
3. In GitHub, open the repository's **Settings › Secrets and variables › Actions** and add
   `APP_URL` (the app's address) and `APP_JOB_KEY` (the key from step 2).

The ABC import calls the app right after its 4 AM member refresh. Notes are stored in Firestore
(`memberNotes`), and each emailed member is recorded in `memberAlerts` so nobody is emailed twice.

## Speed

The service keeps one instance running (`--min-instances 1`) so pages never wait for a cold start. That costs roughly $10 a month while idle. To drop it: `gcloud run services update sigfit-reporting --region us-east1 --min-instances 0`.
