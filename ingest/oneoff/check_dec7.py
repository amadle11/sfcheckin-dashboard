"""One-off: who were the Athletics members with sign_date Dec 7 2026? No names printed."""
import json, os
from google.cloud import bigquery
from google.oauth2 import service_account

info = json.loads(os.environ["GCP_SERVICE_ACCOUNT_JSON"])
c = bigquery.Client(credentials=service_account.Credentials.from_service_account_info(info), project="sigfit")
M = "`sigfit.checkInData.members`"
ATH = "(LOWER(IFNULL(membership_type,'')) LIKE '%athletic%')"

def show(title, sql):
    print(f"\n=== {title}")
    for r in c.query(sql).result():
        print(" | ".join(f"{k}={v}" for k, v in r.items()))

show("Athletics agreements signed Dec 5-8", f"""
SELECT RIGHT(member_id,6) id, membership_type, member_status, is_active, sign_date, begin_date, since_date, created_date,
  expiration_date, renewal_type, term, entry_source, join_status, is_converted_prospect, first_checkin_date, total_checkins,
  COUNT(*) OVER (PARTITION BY member_id) rows_for_member, loaded_at
FROM {M} WHERE {ATH} AND sign_date BETWEEN '2026-12-05' AND '2026-12-08' ORDER BY sign_date, id""")

show("Athletics sign_date per day, Oct 1 on (newest agreement per member)", f"""
WITH a AS (SELECT * FROM {M} WHERE {ATH} QUALIFY ROW_NUMBER() OVER (PARTITION BY member_id ORDER BY sign_date DESC)=1)
SELECT sign_date, COUNT(*) n, COUNTIF(since_date=sign_date) since_same, COUNTIF(since_date<sign_date) since_earlier,
  COUNTIF(created_date<sign_date - 1) created_earlier
FROM a WHERE sign_date >= '2026-10-01' GROUP BY 1 ORDER BY 1""")

show("Other memberships for the Dec 7 people (any type)", f"""
SELECT RIGHT(member_id,6) id, membership_type, sign_date, since_date, member_status
FROM {M} WHERE member_id IN (SELECT member_id FROM {M} WHERE {ATH} AND sign_date='2026-12-07') ORDER BY id, sign_date""")

show("Athletics roster by snapshot day", """
SELECT snapshot_date, SUM(members) total, SUM(IF(is_active, members, 0)) active
FROM `sigfit.checkInData.members_daily` WHERE LOWER(IFNULL(membership_type,'')) LIKE '%athletic%'
GROUP BY 1 ORDER BY 1""")
