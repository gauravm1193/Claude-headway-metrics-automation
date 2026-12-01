#!/bin/bash
# Weekly futures volume multiplier (Milestone Offer + KAM VBR Cohort 1), month-to-date.
# Reads the Databricks PAT from $DATABRICKS_PAT env var (GitHub Actions secret) if set,
# otherwise falls back to the local macOS Keychain (for running this on a Mac directly).
set -euo pipefail

WAREHOUSE_ID="9286fd095d47536d"
HOST="https://dbc-ae6c1ace-c0e9.cloud.databricks.com"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
OUT_DIR="$REPO_DIR/weekly_multiplier_reports"
mkdir -p "$OUT_DIR"
TODAY="$(date +%Y-%m-%d)"
OUT_FILE="$OUT_DIR/futures_multiplier_mtd_${TODAY}.md"
LOG_FILE="$OUT_DIR/cron.log"

log() { echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" >> "$LOG_FILE"; }

PAT="${DATABRICKS_PAT:-}"
if [[ -z "$PAT" ]]; then
  PAT="$(security find-generic-password -a "$USER" -s DATABRICKS_PAT -w 2>/dev/null || true)"
fi
if [[ -z "$PAT" ]]; then
  log "ERROR: no Databricks PAT found (checked \$DATABRICKS_PAT env var and macOS Keychain)"
  exit 1
fi

read -r -d '' SQL << 'EOF' || true
WITH milestone_excluded AS (
  SELECT explode(array(36,108525,126955,163393,167588,290119,447870,559839,592270,757044,814150,866559,933040,973884,998333,1099101,1182402,1236071,1293390,1390916,1409161,1563410,1601803,1613312,1613335,1773655,1906910,2050188,2330572,2381341,2495912,2526402,2668225,2712758,2847184,3152230,3231306,3291017,3375848,3384388,3405602,3449049,3728119,3816899,3853668,3897219,3984975,4285803,4336014,4571033,4600479,4606846,4663598,4664053,4675545,4758673,4951130,4957312,5015348,5126962,5168677,5219713,5660255,5670225,5783947,5787720,5801007,5825314,5851677,5942488,5959430,6084305,6164715,6200027,6292088,6609396,6620480,6734031,6767174,6880238,6990077,7065008,7102376,7118631,7316273,7365357,7461824,7570990,7814470,7867084,7899927,8134007,8173396,8338287,8427666,8479655,8689446,8720524,8755061,8840411,8992876,9010259,9189478,9208673,9317064,9383478,9543120,9586242,9641739,9762949,9982747,9999495,10022687,10317645,10488379,10526986,10569586,10599126,10600824,10610292,10840518,11150429,11270118,11744830,11876941,11918615,12056512,12086623,12143685,12258142,12310480,12315414,12366188,12447224,12615702,12740529,12958792,13001456,13278781,13285432,13699407,13711632,13815059,13871666,14103168,14237642,14469802,14475632,14685975,14768123,14834495,14962990,15003884,15048866,15094493,15099949,15127540,15303229,15413209,15429066,15631853,15816495,15893273,15968199,16392942,16479505,16588330,16591566,16736913,16868038,17507720,18005900,18031106,18205920,18255820,18273420,18280315,18334406,18498113,18666354,18901521,18901527,18901531,18912320,18950074,18956425,19215099,19311201,19418940,19532652,19543873,19661770,25099784,25116672,25128344,25139523,25144706,25243917,25279342,25342318,25361291,25374834,25414260,25541564,25617535,25629442,25679428,25692851,26081752,26205759,26221019,26240855,26357081,26405013,26477665,26525838,26624429,26664184,26690260,26710171,26765225,26767398,26783953,26834965,26920316,26979791,27052544,27057757,27075675,27082922,27163344,27205788,27234211,27326630,27454532,27596384,27598525,27629562,30163330,30206644,30214515,30215488,30272275,30293948,30358401,30374523,30389027,30408693,30422781,30466317,30505378,30509240,30522491,30526365,30577951,30615758,30649334,30738437,30789575,30836804,30841040,30868012,30897830,30903133,30910934,30914779,30928688,30941087,30949297,30960892,30974647,31008747,31067802,31085354,31098305,31103302,31112311,31136066,31136100,31154905,31164264,31173252,31202078,31206904,31230616,31243225,31248960,31284678,31293106,31361482,31376320,31379628,31391549,31401846,31405518,31425863,31468951,31475434,31516614,31521541,31561946,31561950,31592532,31617439,31629582,31641039,31646614,31659353,31666783,31692493,31701022,31701587,31706317,31720843,31749119,31750197,31750588,31808632,31853122,31890218,31910395,31927679,31940562,31941349,31962572,31967453,31975078,31977487,31987779,32009527,32013429,32014261,32021014,32023440,32024834,32026581,32036025,32043905,32054299,32056780,32060288,32064851,32068365,32073748)) AS user_id
  UNION
  SELECT DISTINCT client_user_id AS user_id FROM csk_lakehouse_prod.public_merged_data_ro.pro_prod_referral_mapping_merged WHERE affiliate_id IS NOT NULL
),
milestone_eligible AS (
  SELECT DISTINCT m.user_id, 'Milestone Offer' AS cohort_name
  FROM csk_lakehouse_prod.public_merged_data_ro.pro_prod_user_milestone_progress_merged m
  LEFT ANTI JOIN milestone_excluded e ON m.user_id = e.user_id
  WHERE m.milestone_id = 1 AND m.end_date < current_timestamp()
),
vbr_excluded AS (
  SELECT explode(array(25498789,6571856,1227,18901499,30286667,16964841,30122276,17227869,36,18999982,18900469,18900488,35,17525311,19654662,20923142,9334609,16964014,20649013,16185380,18900448,18891748,18900487,18900477,20318450,19911429,14271735,1373357)) AS user_id
  UNION
  SELECT DISTINCT client_user_id AS user_id FROM csk_lakehouse_prod.public_merged_data_ro.pro_prod_referral_mapping_merged WHERE affiliate_id IS NOT NULL
),
vbr_eligible AS (
  SELECT DISTINCT p.user_id, 'KAM VBR Cohort 1' AS cohort_name
  FROM csk_lakehouse_prod.public_merged_data_ro.pro_prod_user_vbr_progress_merged p
  LEFT ANTI JOIN vbr_excluded e ON p.user_id = e.user_id
  WHERE CAST(p.cohort_id AS STRING) = '1'
    AND CAST(p.start_date AS DATE) >= DATE '2026-07-14'
),
eligible_all AS (
  SELECT user_id, cohort_name FROM milestone_eligible
  UNION ALL
  SELECT user_id, cohort_name FROM vbr_eligible
),
mtd AS (
  SELECT date_trunc('month', current_date()) AS mstart, current_date() AS mend
),
orders_base AS (
  SELECT o.order_id, COALESCE(w.user_id, s.user_id) AS user_id,
         DATE(FROM_UTC_TIMESTAMP(o.executed_at,'Asia/Kolkata')) AS d_ist,
         o.executed_quote_qty * CAST(o.quote_currency_inr_rate AS FLOAT) AS vol_inr
  FROM (SELECT * FROM csk_lakehouse_prod.public_merged_data.futures_os_prod_orders_merged _mo
        WHERE NOT EXISTS (
          SELECT 1 FROM csk_lakehouse_prod.public_merged_data_ro.pro_prod_inr_futures_subaccounts_merged _mt
          WHERE _mt.subaccount_id = _mo.user_custody_wallet_id AND lower(_mt.tenant) = 'minted')) o
  LEFT JOIN csk_lakehouse_prod.public_merged_data.user_custody_wallets_merged w ON w.id = o.user_custody_wallet_id
  LEFT JOIN csk_lakehouse_prod.public_merged_data_ro.pro_prod_inr_futures_subaccounts_merged s ON s.subaccount_id = o.user_custody_wallet_id
  WHERE o.status IN ('EXECUTED','PARTIALLY_EXECUTED')
    AND o.source IN ('CS_PRO','PRO_INR_FUTURES','API_TRADING','CSK','INR_FUTURES')
    AND o.user_custody_wallet_id NOT IN (18999982,18900469,18900488,35,17525311,19654662,20923142,9334609,16964014,20649013,16185380,18900448,18891748,18900487,18900477,20318450,19911429,14271735)
),
eligible_futures_vol AS (
  SELECT ea.cohort_name, SUM(ob.vol_inr) AS eligible_futures_vol_inr, COUNT(DISTINCT ea.user_id) AS eligible_user_count
  FROM eligible_all ea
  JOIN orders_base ob ON ob.user_id = ea.user_id
  CROSS JOIN mtd
  WHERE ob.d_ist BETWEEN mtd.mstart AND mtd.mend
  GROUP BY ea.cohort_name
),
retail_spot_vol AS (
  SELECT SUM(CASE WHEN t.deposit_currency='inr' THEN t.deposit_amount ELSE t.destination_amount END) AS retail_spot_vol_inr
  FROM csk_lakehouse_prod.public_facts.cs_trades t
  CROSS JOIN mtd
  WHERE t.order_source='CSK_KUBER' AND t.status='SUCCESS'
    AND DATE(t.created_at) BETWEEN mtd.mstart AND mtd.mend
)
SELECT ef.cohort_name,
       (SELECT mstart FROM mtd) AS period_start,
       (SELECT mend FROM mtd) AS period_end,
       ef.eligible_user_count,
       ROUND(ef.eligible_futures_vol_inr) AS eligible_futures_volume_inr,
       ROUND((SELECT retail_spot_vol_inr FROM retail_spot_vol)) AS total_retail_spot_volume_inr,
       ROUND(ef.eligible_futures_vol_inr / NULLIF((SELECT retail_spot_vol_inr FROM retail_spot_vol),0), 3) AS volume_multiplier
FROM eligible_futures_vol ef
ORDER BY ef.cohort_name
EOF

PAYLOAD="$(jq -n --arg wh "$WAREHOUSE_ID" --arg sql "$SQL" \
  '{warehouse_id: $wh, statement: $sql, wait_timeout: "30s", format: "JSON_ARRAY", disposition: "INLINE"}')"

SUBMIT_RESP="$(curl -sS -X POST "$HOST/api/2.0/sql/statements" \
  -H "Authorization: Bearer $PAT" \
  -H "Content-Type: application/json" \
  -d "$PAYLOAD")"

STATEMENT_ID="$(echo "$SUBMIT_RESP" | jq -r '.statement_id // empty')"
STATE="$(echo "$SUBMIT_RESP" | jq -r '.status.state // empty')"

if [[ -z "$STATEMENT_ID" ]]; then
  log "ERROR: submit failed: $SUBMIT_RESP"
  exit 1
fi

RESP="$SUBMIT_RESP"
ATTEMPTS=0
while [[ "$STATE" != "SUCCEEDED" && "$STATE" != "FAILED" && "$STATE" != "CANCELED" && "$ATTEMPTS" -lt 30 ]]; do
  sleep 3
  RESP="$(curl -sS "$HOST/api/2.0/sql/statements/$STATEMENT_ID" -H "Authorization: Bearer $PAT")"
  STATE="$(echo "$RESP" | jq -r '.status.state // empty')"
  ATTEMPTS=$((ATTEMPTS+1))
done

if [[ "$STATE" != "SUCCEEDED" ]]; then
  log "ERROR: query did not succeed (state=$STATE): $RESP"
  exit 1
fi

{
  echo "# Weekly Futures Volume Multiplier — Month to Date"
  echo
  echo "**Generated:** $(date '+%Y-%m-%d %H:%M %Z')"
  echo
  echo "| Cohort | Eligible Users | Period Start | Period End | Eligible Futures Volume (INR) | Total Retail Spot Volume (INR) | Volume Multiplier |"
  echo "|---|---:|---|---|---:|---:|---:|"
  echo "$RESP" | jq -r '.result.data_array[] | "| \(.[0]) | \(.[3]) | \(.[1]) | \(.[2]) | \(.[4]) | \(.[5]) | \(.[6]) |"'
} > "$OUT_FILE"

log "OK: report written to $OUT_FILE"
echo "Report written to $OUT_FILE"
