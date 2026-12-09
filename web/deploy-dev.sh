#!/usr/bin/env bash
# Deploys the DEV copy of the Sig Fit app, to try changes before they go live.
# Run in Google Cloud Shell from the repo root:
#
#   bash web/deploy-dev.sh                 # deploys the code you have checked out
#   bash web/deploy-dev.sh some-branch     # gets that branch from GitHub first, then deploys it
#   bash web/deploy-dev.sh --copy-live     # also refreshes dev's data with a copy of the live data
#
# The dev copy is walled off from the live app:
#  - its own Cloud Run service (sigfit-reporting-dev) and its own link
#  - its own Firestore database ("sigfit-dev"), so test time off, people and settings never touch live
#  - its own service account that can only READ BigQuery and can only use the dev database
#  - no scheduled jobs, and every email goes to the admin(s) below instead of staff or Pablo
#  - scales to zero when nobody is using it, so it costs pennies
# The live app is still deployed only by web/cloud-setup.sh, from main.
set -euo pipefail

PROJECT=sigfit
REGION=us-east1
SERVICE=sigfit-reporting-dev
DB=sigfit-dev
SA_NAME=sigfit-reporting-dev
SA="$SA_NAME@$PROJECT.iam.gserviceaccount.com"
LIVE_SERVICE=sigfit-reporting
BUCKET="gs://$PROJECT-dev-copies"

say() { printf '\n\033[1m%s\033[0m\n' "$*"; }
cd "$(dirname "$0")/.."

COPY_LIVE=0; BRANCH=""
for a in "$@"; do
  case "$a" in
    --copy-live) COPY_LIVE=1 ;;
    -*) echo "Unknown option $a"; exit 1 ;;
    *) BRANCH="$a" ;;
  esac
done

# Switch to the branch first, then start again so the branch's own copy of this script runs.
if [ -n "$BRANCH" ]; then
  say "Getting $BRANCH from GitHub"
  git fetch origin "$BRANCH"
  git checkout -f -B "$BRANCH" FETCH_HEAD
  ARGS=(); [ "$COPY_LIVE" = 1 ] && ARGS+=(--copy-live)
  exec bash web/deploy-dev.sh "${ARGS[@]}"
fi
echo "Deploying to DEV: branch $(git rev-parse --abbrev-ref HEAD), commit $(git log -1 --format='%h %s')"

gcloud config set project "$PROJECT" >/dev/null
ADMIN_EMAIL=$(gcloud config get-value account 2>/dev/null)
read -r -p "Admin Google account for the dev copy (gets every dev email) [$ADMIN_EMAIL]: " INPUT
ADMIN_EMAIL=${INPUT:-$ADMIN_EMAIL}

say "1/4  Dev database"
if ! gcloud firestore databases describe --database="$DB" >/dev/null 2>&1; then
  gcloud firestore databases create --database="$DB" --location=nam5 --type=firestore-native
else
  echo "Already exists."
fi

say "2/4  Dev service account (read-only BigQuery, dev database only)"
if ! gcloud iam service-accounts describe "$SA" >/dev/null 2>&1; then
  gcloud iam service-accounts create "$SA_NAME" --display-name="Sig Fit app (dev copy)"
  sleep 10
fi
for ROLE in roles/bigquery.jobUser roles/bigquery.dataViewer; do
  gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" --role="$ROLE" \
    --condition=None >/dev/null
done
gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$SA" --role=roles/datastore.user \
  --condition="expression=resource.name==\"projects/$PROJECT/databases/$DB\",title=dev-database-only" >/dev/null
echo "Done."

grant() { gcloud secrets add-iam-policy-binding "$1" --member="serviceAccount:$SA" --role=roles/secretmanager.secretAccessor >/dev/null; }
if ! gcloud secrets describe auth-secret-dev >/dev/null 2>&1; then
  printf '%s' "$(openssl rand -base64 32)" | gcloud secrets create auth-secret-dev --data-file=- >/dev/null
fi
grant auth-secret-dev
grant google-client-secret
SECRETS="AUTH_SECRET=auth-secret-dev:latest,AUTH_GOOGLE_SECRET=google-client-secret:latest"
if gcloud secrets describe abc-app-id >/dev/null 2>&1; then
  grant abc-app-id; grant abc-app-key
  SECRETS="$SECRETS,ABC_APP_ID=abc-app-id:latest,ABC_APP_KEY=abc-app-key:latest"
fi

if [ "$COPY_LIVE" = 1 ]; then
  say "Copying the live data into dev (replaces what's in dev, live is only read)"
  gcloud storage buckets describe "$BUCKET" >/dev/null 2>&1 || gcloud storage buckets create "$BUCKET" --location=US
  STAMP=$(date -u +%Y%m%d-%H%M%S)
  gcloud firestore export "$BUCKET/$STAMP" --database='(default)'
  gcloud firestore import "$BUCKET/$STAMP" --database="$DB"
  echo "Dev now has a copy of the live data from $STAMP UTC. Dev emails still go only to $ADMIN_EMAIL."
fi

say "3/4  Building and deploying the dev copy (3-5 min)"
NEW=0
gcloud run services describe "$SERVICE" --region "$REGION" >/dev/null 2>&1 || NEW=1
# Same Google sign-in client as the live app; dev's link is added to it once (step 4).
CLIENT_ID=$(gcloud run services describe "$LIVE_SERVICE" --region "$REGION" --format=json 2>/dev/null | python3 -c '
import json, sys
try:
    env = json.load(sys.stdin)["spec"]["template"]["spec"]["containers"][0].get("env", [])
    print(next((e.get("value", "") for e in env if e["name"] == "AUTH_GOOGLE_ID"), ""))
except Exception:
    print("")' || true)
gcloud run deploy "$SERVICE" --source web --region "$REGION" --quiet \
  --service-account "$SA" --allow-unauthenticated \
  --min-instances 0 --max-instances 2 --cpu-boost \
  --update-env-vars "APP_ENV=dev,STORE=firestore,FIRESTORE_DATABASE=$DB,BQ_PROJECT=$PROJECT,AUTH_TRUST_HOST=true,ADMIN_EMAILS=$ADMIN_EMAIL,AUTH_GOOGLE_ID=${CLIENT_ID:-not-set-yet}" \
  --update-secrets "$SECRETS"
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

if [ "$NEW" = 0 ]; then
  say "Done. Dev is updated: $PUBLIC_URL"
  exit 0
fi

say "4/4  Let Google sign-in work on the dev link (one time, 1 minute)"
cat <<EOF
Open: https://console.cloud.google.com/auth/clients?project=$PROJECT
Click the "Sig Fit Reporting" web client and ADD (keep the live ones):

  Authorized JavaScript origin: $URL
  Authorized redirect URI:      $URL/api/auth/callback/google

Save. It can take a few minutes to start working.
EOF
say "Then open $PUBLIC_URL and sign in as $ADMIN_EMAIL."
echo "Dev starts empty. To fill it with a copy of the live data: bash web/deploy-dev.sh --copy-live"
