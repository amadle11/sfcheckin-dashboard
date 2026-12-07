// Which copy of the app this is. The dev copy (APP_ENV=dev, set by deploy-dev.sh) has its
// own Firestore database, never writes to BigQuery, runs no scheduled jobs, and sends every
// email to the admins in ADMIN_EMAILS instead of to staff or Pablo.
export const isDev = () => process.env.APP_ENV === "dev";

/** Who gets the dev copy's emails: the admins named when it was deployed. */
export const devMailTo = () =>
  (process.env.ADMIN_EMAILS || "").split(",").map((e) => e.trim().toLowerCase()).filter(Boolean);
