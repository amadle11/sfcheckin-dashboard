#!/usr/bin/env bash
# One-time setup + deploy of Sig Fit Reporting to Cloud Run in the sigfit project.
# Run in Google Cloud Shell from the repo root:   bash web/cloud-setup.sh
# Safe to re-run: every step skips what already exists. Re-running also redeploys.
set -euo pipefail

PROJECT=sigfit
REGION=us-east1
SERVICE=sigfit-reporting
SA_NAME=sigfit-reporting
SA="$SA_NAME@$PROJECT.iam.gserviceaccount.com"

say() { printf '\n\033[1m%s\033[0m\n' "$*"; }
cd "$(dirname "$0")/.."

# This is the LIVE app staff use. Only main goes live; try other branches on dev first
# (bash web/deploy-dev.sh <branch>).
BRANCH_NOW=$(git rev-parse --abbrev-ref HEAD 2>/dev/null || echo "?")
if [ "$BRANCH_NOW" != "main" ]; then
  echo "You're on '$BRANCH_NOW', not main. This deploys to the LIVE app."
  read -r -p "Type LIVE to deploy it anyway, or press Enter to stop: " SURE
  [ "$SURE" = "LIVE" ] || { echo "Stopped. Nothing changed."; exit 1; }
fi

gcloud config set project "$PROJECT" >/dev/null

ADMIN_EMAIL=$(gcloud config get-value account 2>/dev/null)
read -r -p "Admin Google account for the app [$ADMIN_EMAIL]: " INPUT
ADMIN_EMAIL=${INPUT:-$ADMIN_EMAIL}

say "1/5  Turning on Cloud Run, Firestore, Secret Manager and build services (1-2 min)"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
  firestore.googleapis.com secretmanager.googleapis.com sheets.googleapis.com cloudscheduler.googleapis.com

say "2/5  Firestore database for people and projects"
if ! gcloud firestore databases describe --database="(default)" >/dev/null 2>&1; then
  gcloud firestore databases create --location=nam5 --type=firestore-native
else
  echo "Already exists."
fi

say "3/5  Service account for the app"
if ! gcloud iam service-accounts describe "$SA" >/dev/null 2>&1; then
  gcloud iam service-accounts create "$SA_NAME" --display-name="Sig Fit Reporting app"
  sleep 10
fi
for ROLE in roles/bigquery.jobUser roles/bigquery.dataViewer roles/datastore.user; do
  gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" --role="$ROLE" \
    --condition=None >/dev/null
done
# Write access so the app can load today's check-ins itself (bq's dataset-level grant
# fails in Cloud Shell, so this is project-wide; the project holds only Sig Fit data).
gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" \
  --role=roles/bigquery.dataEditor --condition=None >/dev/null
echo "Can read BigQuery, load check-ins and use Firestore."
# Newer projects build with the default compute account, which needs this role to deploy from source.
PN=$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')
gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$PN-compute@developer.gserviceaccount.com" \
  --role=roles/run.builder --condition=None >/dev/null
echo "Build account can build and deploy."

secret() { # name value
  if gcloud secrets describe "$1" >/dev/null 2>&1; then
    printf '%s' "$2" | gcloud secrets versions add "$1" --data-file=- >/dev/null
  else
    printf '%s' "$2" | gcloud secrets create "$1" --data-file=- >/dev/null
  fi
  gcloud secrets add-iam-policy-binding "$1" --member="serviceAccount:$SA" \
    --role=roles/secretmanager.secretAccessor >/dev/null
}

if ! gcloud secrets describe auth-secret >/dev/null 2>&1; then
  secret auth-secret "$(openssl rand -base64 32)"
fi
gcloud secrets describe google-client-secret >/dev/null 2>&1 || secret google-client-secret "not-set-yet"

# ABC API keys, so the app can check ABC for new Athletics signups every hour.
# Asked once; the same App ID / App Key as the GitHub secrets ABC_APP_ID / ABC_APP_KEY.
ABC_SECRETS=""
if ! gcloud secrets describe abc-app-id >/dev/null 2>&1; then
  echo
  echo "ABC API keys (same as in GitHub; leave blank to skip for now)."
  read -r -p "ABC App ID: " ABC_ID
  read -r -s -p "ABC App Key (hidden): " ABC_KEY; echo
  if [ -n "$ABC_ID" ] && [ -n "$ABC_KEY" ]; then
    secret abc-app-id "$ABC_ID"
    secret abc-app-key "$ABC_KEY"
  fi
fi
if gcloud secrets describe abc-app-id >/dev/null 2>&1; then
  ABC_SECRETS=",ABC_APP_ID=abc-app-id:latest,ABC_APP_KEY=abc-app-key:latest"
fi

say "4/5  Building and deploying the app (3-5 min)"
EXISTING_ID=$(gcloud run services describe "$SERVICE" --region "$REGION" --format=json 2>/dev/null | python3 -c '
import json, sys
try:
    env = json.load(sys.stdin)["spec"]["template"]["spec"]["containers"][0].get("env", [])
    print(next((e.get("value", "") for e in env if e["name"] == "AUTH_GOOGLE_ID"), ""))
except Exception:
    print("")' || true)
gcloud run deploy "$SERVICE" --source web --region "$REGION" --quiet \
  --service-account "$SA" --allow-unauthenticated \
  --min-instances 1 --cpu-boost \
  --update-env-vars "STORE=firestore,BQ_PROJECT=$PROJECT,AUTH_TRUST_HOST=true,ADMIN_EMAILS=$ADMIN_EMAIL,AUTH_GOOGLE_ID=${EXISTING_ID:-not-set-yet}" \
  --update-secrets "AUTH_SECRET=auth-secret:latest,AUTH_GOOGLE_SECRET=google-client-secret:latest$ABC_SECRETS"
URL=$(gcloud run services describe "$SERVICE" --region "$REGION" --format='value(status.url)')
# Keep a custom domain (e.g. https://sigfitoperations.com) once APP_URL points at one; else use the run.app address.
CUR_APP_URL=$(gcloud run services describe "$SERVICE" --region "$REGION" --format=json \
  | python3 -c 'import json,sys
env = json.load(sys.stdin)["spec"]["template"]["spec"]["containers"][0].get("env", [])
print(next((e.get("value", "") for e in env if e["name"] == "APP_URL"), ""))' 2>/dev/null || true)
case "$CUR_APP_URL" in
  https://*.run.app|"") PUBLIC_URL="$URL" ;;
  *) PUBLIC_URL="$CUR_APP_URL" ;;
esac
gcloud run services update "$SERVICE" --region "$REGION" --update-env-vars "APP_URL=$PUBLIC_URL,AUTH_URL=$PUBLIC_URL" --quiet >/dev/null

# Scheduled jobs: Cloud Scheduler calls the app with the key from Settings > Scheduled jobs.
JOB_KEY=$(curl -fsS -H "Authorization: Bearer $(gcloud auth print-access-token)" \
  "https://firestore.googleapis.com/v1/projects/$PROJECT/databases/(default)/documents/settings/app?mask.fieldPaths=jobKey" 2>/dev/null \
  | python3 -c 'import json,sys; print(json.load(sys.stdin).get("fields",{}).get("jobKey",{}).get("stringValue",""))' 2>/dev/null || true)
schedule() { # name cron path
  local ARGS=(--location "$REGION" --schedule "$2" --time-zone "America/New_York"
    --uri "$URL$3" --http-method POST --attempt-deadline 180s)
  if gcloud scheduler jobs describe "$1" --location "$REGION" >/dev/null 2>&1; then
    gcloud scheduler jobs update http "$1" "${ARGS[@]}" --update-headers "Authorization=Bearer $JOB_KEY" --quiet >/dev/null
  else
    gcloud scheduler jobs create http "$1" "${ARGS[@]}" --headers "Authorization=Bearer $JOB_KEY" --quiet >/dev/null
  fi
}
if [ -n "$JOB_KEY" ]; then
  schedule athletics-new-members "5 * * * *" /api/jobs/athletics
  echo "Hourly Athletics check scheduled (5 past every hour)."
  schedule checkins-import "*/15 * * * *" /api/jobs/checkins
  echo "Check-in import scheduled (every 15 minutes)."
else
  echo "No key under Settings > Scheduled jobs yet, so the Athletics check and check-in import aren't scheduled. Make one and re-run."
fi

if [ -n "$EXISTING_ID" ] && [ "$EXISTING_ID" != "not-set-yet" ]; then
  say "Done. The app is updated: $PUBLIC_URL"
  exit 0
fi

say "5/5  Google sign-in (one-time, about 2 minutes in the browser)"
cat <<EOF
Open: https://console.cloud.google.com/auth/clients/create?project=$PROJECT

  If it asks you to configure the consent screen first: App name "Sig Fit Reporting",
  your email for support and contact, Audience = External, then come back to the link.

  Application type:            Web application
  Name:                        Sig Fit Reporting
  Authorized JavaScript origin: $URL
  Authorized redirect URI:      $URL/api/auth/callback/google

Click Create, then paste the two values it shows below.
EOF
read -r -p "Client ID: " CLIENT_ID
read -r -s -p "Client secret (hidden): " CLIENT_SECRET; echo
secret google-client-secret "$CLIENT_SECRET"
gcloud run services update "$SERVICE" --region "$REGION" --quiet \
  --update-env-vars "AUTH_GOOGLE_ID=$CLIENT_ID" \
  --update-secrets "AUTH_GOOGLE_SECRET=google-client-secret:latest" >/dev/null

say "All set. Open $PUBLIC_URL and sign in as $ADMIN_EMAIL."
echo "If Google says the app isn't verified, that's expected for an internal app: click Continue."
echo "Under Google Auth Platform > Audience, click 'Publish app' so staff outside your account can sign in."
