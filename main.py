import os
import re
import time
import asyncio
import aiohttp
import requests
import pandas as pd
from datetime import datetime, timedelta
from aiohttp import ClientTimeout, TCPConnector
from aiolimiter import AsyncLimiter
from asyncio import Semaphore
from requests.auth import HTTPBasicAuth
from tqdm.asyncio import tqdm_asyncio
import base64
from email.message import EmailMessage
from io import BytesIO
import json
# ==========================================================
# GMAIL CONFIG (GLOBAL) — Gmail API + OAuth2 refresh token
# ==========================================================
GMAIL_CLIENT_ID = os.getenv("GMAIL_CLIENT_ID")
GMAIL_CLIENT_SECRET = os.getenv("GMAIL_CLIENT_SECRET")
GMAIL_REFRESH_TOKEN = os.getenv("GMAIL_REFRESH_TOKEN")
EMAIL_SENDER = os.getenv("GMAIL_USERNAME")  # the mailbox that granted consent
EMAIL_TO = [
    "nandhinipv@zenduit.com","nikithavinod@zenduit.com","abidali@gofleet.com","yaseenshafiq@gofleet.com","rizamae@gofleet.com","amaansardar@zenduit.com"
]
# Optional one-off run (Run workflow form). Blank = the normal daily report.
# A one-off run emails only the first address above, not the whole team.
REPORT_START = (os.getenv("REPORT_START") or "").strip()  # YYYY-MM-DD
REPORT_END = (os.getenv("REPORT_END") or "").strip()      # YYYY-MM-DD, inclusive
ICCID_PREFIXES = tuple(p.strip() for p in (os.getenv("ICCID_PREFIXES") or "").split(",") if p.strip())
IS_ONE_OFF = bool(REPORT_START or REPORT_END or ICCID_PREFIXES)
if IS_ONE_OFF:
    EMAIL_TO = EMAIL_TO[:1]
if bool(REPORT_START) != bool(REPORT_END):
    raise RuntimeError("Fill in both the start date and the end date, or leave both blank")
if not all([GMAIL_CLIENT_ID, GMAIL_CLIENT_SECRET, GMAIL_REFRESH_TOKEN, EMAIL_SENDER]):
    raise RuntimeError(
        "❌ Gmail OAuth2 credentials not found in environment variables "
        "(need GMAIL_CLIENT_ID, GMAIL_CLIENT_SECRET, GMAIL_REFRESH_TOKEN, GMAIL_USERNAME)"
    )
# ==========================================================
# CONFIG
# ==========================================================
ONE_NCE = {
    "url": "https://api.1nce.com",
    "username": os.getenv("ONE_NCE_USERNAME"),
    "password": os.getenv("ONE_NCE_PASSWORD")
}
# 1NCE retires Management API v1 on 31 Dec 2026. Set ONE_NCE_API_VERSION=v2 to switch.
ONE_NCE_API = os.getenv("ONE_NCE_API_VERSION") or "v1"
# Zenduit (Trax) devices are read from the Zoho Analytics table "Zenduit Devices"
# instead of calling Trax Admin directly (Trax sits behind Cloudflare, which
# blocks GitHub runners with a 403 challenge page).
ZA_BASE_URL = "https://analyticsapi.zoho.com/restapi/v2"
ZA_ORG_ID = os.getenv("ZOHO_ANALYTICS_ORG_ID") or "67409019"  # Fleet Solutions
ZA_WORKSPACE_ID = os.getenv("ZOHO_ANALYTICS_WORKSPACE_ID") or "953790000013364003"  # Business Intelligence - GF & ZIT
ZA_DEVICES_TABLE = "Zenduit Devices"
ZA_POLL_SECONDS = 5
ZA_MAX_WAIT_SECONDS = 600
PAGE_SIZE = 100
MAX_RPS = 10  # 1NCE default limit; 15 caused the 429 errors
CONCURRENT_REQUESTS = 15
USAGE_RETRIES = 4
MAX_NCE_FAILED_SHARE = 0.05  # stop instead of emailing a report with no usage
OUTPUT_EXCEL = r"C:\Users\suppo\PyCharmMiscProject\.venv\Billing_audit_engine\OP\final_overconsumption_report.xlsx"
# ==========================================================
# AUTH
# ==========================================================
# One Zoho OAuth client is used, for Zoho Analytics only (scope
# ZohoAnalytics.data.read). The ZOHO_ANALYTICS_* secrets win if set; otherwise
# the existing ZOHO_* secrets are used.
zoho_analytics = {
    "client_id": os.environ.get("ZOHO_ANALYTICS_CLIENT_ID") or os.environ.get("ZOHO_CLIENT_ID"),
    "client_secret": os.environ.get("ZOHO_ANALYTICS_CLIENT_SECRET") or os.environ.get("ZOHO_CLIENT_SECRET"),
    "refresh_token": os.environ.get("ZOHO_ANALYTICS_REFRESH_TOKEN") or os.environ.get("ZOHO_REFRESH_TOKEN"),
}
def _iccid_key(value):
    """Key used to match a carrier ICCID to the SIM stored in Zenduit Devices.
    The same SIM is written two ways: 19 digits (as Monogoto and 1NCE report
    it) or 20 digits with the check digit on the end (as it is often typed
    into Zenduit), sometimes with a trailing 'F'. Comparing the first 19
    digits matches both. Checked 23 Dec 2026: exact matching found a device
    for only 150 of 1,104 Monogoto SIMs; this key finds 661."""
    digits = re.sub(r"\D", "", "" if value is None else str(value))
    if len(digits) >= 19:
        return digits[:19]
    return digits or None
def get_1nce_token():
    r = requests.post(
        f"{ONE_NCE['url']}/management-api/oauth/token",
        data={"grant_type": "client_credentials"},
        auth=HTTPBasicAuth(ONE_NCE["username"], ONE_NCE["password"]),
        timeout=30
    )
    r.raise_for_status()
    return r.json()["access_token"]
def get_access_token(creds=None, label="Zoho Analytics"):
    creds = creds or zoho_analytics
    r = requests.post(
        "https://accounts.zoho.com/oauth/v2/token",
        data={
            "refresh_token": creds["refresh_token"],
            "client_id": creds["client_id"],
            "client_secret": creds["client_secret"],
            "grant_type": "refresh_token"
        },
        timeout=30
    )
    data = r.json()
    if r.status_code != 200 or "access_token" not in data:
        raise RuntimeError(
            f"{label} OAuth failed | status={r.status_code} | response={data}"
        )
    return data["access_token"]
def get_gmail_access_token():
    """Exchange the long-lived refresh token for a short-lived Gmail access token."""
    r = requests.post(
        "https://oauth2.googleapis.com/token",
        data={
            "client_id": GMAIL_CLIENT_ID,
            "client_secret": GMAIL_CLIENT_SECRET,
            "refresh_token": GMAIL_REFRESH_TOKEN,
            "grant_type": "refresh_token"
        },
        timeout=30
    )
    data = r.json()
    if r.status_code != 200 or "access_token" not in data:
        raise RuntimeError(
            f"Gmail OAuth failed | status={r.status_code} | response={data}"
        )
    return data["access_token"]
# ==========================================================
# 1NCE SIM INVENTORY (BASE)
# ==========================================================
def fetch_all_sims(token):
    headers = {"Authorization": f"Bearer {token}"}
    page = 1
    rows = []
    while True:
        r = requests.get(
            f"{ONE_NCE['url']}/management-api/{ONE_NCE_API}/sims",
            headers=headers,
            params={"page": page, "pageSize": PAGE_SIZE},
            timeout=30
        )
        r.raise_for_status()
        batch = r.json()
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < PAGE_SIZE:
            break
        page += 1

    df = pd.DataFrame(rows)
    df["iccid"] = df["iccid"].where(df["iccid"].notna(), None)
    df["iccid"] = df["iccid"].astype(str).str.strip()
    df.loc[df["iccid"].isin(["None", "nan", ""]), "iccid"] = None
    return df[["iccid"]].rename(columns={"iccid": "ICCID"})
# ==========================================================
# 1NCE USAGE (T31–T1)
# ==========================================================
RETRYABLE = {429, 500, 502, 503, 504, "error"}
async def fetch_usage(session, limiter, sem, token, iccid, start_dt, end_dt):
    """FIX: a failed call used to be returned as 0 MB, which is
    indistinguishable from a SIM that really used nothing. Now it retries
    rate-limit / server errors and, if it still fails, returns usage=None
    plus the HTTP status so the row can be flagged instead of hidden."""
    url = f"{ONE_NCE['url']}/management-api/{ONE_NCE_API}/sims/{iccid}/usage"
    headers = {"Authorization": f"Bearer {token}"}
    # 1NCE accepts dates only (YYYY-MM-DD). A time part returns 400.
    params = {
        "start_dt": start_dt.strftime("%Y-%m-%d"),
        "end_dt": end_dt.strftime("%Y-%m-%d")
    }
    status, body = None, ""
    for attempt in range(1, USAGE_RETRIES + 1):
        async with limiter, sem:
            try:
                async with session.get(url, headers=headers, params=params) as r:
                    status = r.status
                    if status == 200:
                        payload = await r.json()
                        total = sum(
                            float((s.get("data") or {}).get("volume") or 0)
                            for s in payload.get("stats", [])
                            if s.get("date") != "TOTAL"
                        )
                        return {
                            "ICCID": iccid,
                            "1NCE_MB_T31_T1": round(total, 2),
                            "1NCE_fetch_status": "ok",
                        }
                    body = (await r.text())[:200]
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                status, body = "error", str(e)[:200]
        # back off outside the semaphore so other SIMs keep moving
        if status in RETRYABLE and attempt < USAGE_RETRIES:
            await asyncio.sleep(2 ** attempt)
            continue
        break
    return {
        "ICCID": iccid,
        "1NCE_MB_T31_T1": None,
        "1NCE_fetch_status": f"failed {status}: {body}",
    }
async def fetch_all_usage(token, iccids, start_dt, end_dt):
    iccids = [i for i in iccids if i]  # FIX: don't call /sims/None/usage
    timeout = ClientTimeout(sock_connect=20, sock_read=60)
    connector = TCPConnector(limit=CONCURRENT_REQUESTS)
    limiter = AsyncLimiter(MAX_RPS, 1)
    sem = Semaphore(CONCURRENT_REQUESTS)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        tasks = [
            fetch_usage(session, limiter, sem, token, iccid, start_dt, end_dt)
            for iccid in iccids
        ]
        results = []
        for f in tqdm_asyncio.as_completed(tasks, total=len(tasks), desc="Fetching 1NCE usage"):
            results.append(await f)
        return pd.DataFrame(results, columns=["ICCID", "1NCE_MB_T31_T1", "1NCE_fetch_status"])
# ==========================================================
# ZENDUIT DEVICES (from Zoho Analytics)
# ==========================================================
def _za_request(token, url, params=None, timeout=120):
    r = requests.get(
        url,
        headers={
            "Authorization": f"Zoho-oauthtoken {token}",
            "ZANALYTICS-ORGID": ZA_ORG_ID,
        },
        params=params,
        timeout=timeout
    )
    if r.status_code != 200:
        hint = ""
        if r.status_code in (401, 403) or "scope" in r.text.lower():
            hint = (
                " | The Zoho token probably lacks the ZohoAnalytics.data.read scope: "
                "create a refresh token with that scope and store it as ZOHO_REFRESH_TOKEN."
            )
        raise RuntimeError(
            f"Zoho Analytics request failed | status={r.status_code} | "
            f"url={url} | response={r.text[:300]}{hint}"
        )
    return r
def za_export_sql(token, sql):
    """Run a SELECT in Zoho Analytics through the asynchronous bulk export API
    (create job -> poll -> download) and return the result as a DataFrame of
    strings. Strings matter: ICCIDs are 19-20 digit numbers."""
    r = _za_request(
        token,
        f"{ZA_BASE_URL}/bulk/workspaces/{ZA_WORKSPACE_ID}/data",
        params={"CONFIG": json.dumps({"sqlQuery": sql, "responseFormat": "csv"})}
    )
    job_id = r.json()["data"]["jobId"]
    job_url = f"{ZA_BASE_URL}/bulk/workspaces/{ZA_WORKSPACE_ID}/exportjobs/{job_id}"
    deadline = time.time() + ZA_MAX_WAIT_SECONDS
    while True:
        info = _za_request(token, job_url).json()["data"]
        code = str(info.get("jobCode"))
        if code == "1004":  # completed
            break
        if code in ("1003", "1005"):  # error / not found
            raise RuntimeError(f"Zoho Analytics export job {job_id} failed | {info}")
        if time.time() > deadline:
            raise RuntimeError(
                f"Zoho Analytics export job {job_id} not finished after "
                f"{ZA_MAX_WAIT_SECONDS}s | last status={info}"
            )
        time.sleep(ZA_POLL_SECONDS)
    r = _za_request(token, f"{job_url}/data", timeout=300)
    return pd.read_csv(
        BytesIO(r.content), dtype=str, keep_default_na=False, encoding="utf-8-sig"
    )
def fetch_zenduit_devices(token):
    """Read the device list from the Zoho Analytics table "Zenduit Devices".
    Column mapping (Analytics -> report):
      SIM -> Zenduit_SIM (matched to the 1NCE ICCID on its first 19 digits),
      Serial -> Device_Serial, Data_Plan -> Zenduit_Data_Plan,
      Company_Name -> CompanyName,
      Internal_crm_account_id -> account_id, Internal_account_name -> account_name.
    The account columns replace the old Zoho CRM Subscriptions lookup."""
    print(f'Fetching "{ZA_DEVICES_TABLE}" from Zoho Analytics...')
    df = za_export_sql(
        token,
        'select "SIM", "Serial", "serial_number", "Data_Plan", "Company_Name", "CreationDate", "Status", '
        '"Internal_crm_account_id", "Internal_account_name" '
        f'from "{ZA_DEVICES_TABLE}"'
    )
    if df.empty:
        # An empty device list would flag every SIM as overconsuming / unmapped.
        raise RuntimeError(f'Zoho Analytics table "{ZA_DEVICES_TABLE}" returned 0 rows — report not sent')
    # The table is a synced copy of Trax, so show how recent it is.
    print(f"ℹ️ Rows: {len(df)} | newest device CreationDate in table: {df['CreationDate'].max()}")
    for col in ("SIM", "Serial", "serial_number", "Company_Name",
                "Internal_crm_account_id", "Internal_account_name"):
        df[col] = df[col].astype(str).str.strip()
        df.loc[df[col].isin(["None", "nan", "null", ""]), col] = None
    df["Zenduit_SIM"] = df["SIM"]
    df["ICCID_KEY"] = df["SIM"].map(_iccid_key)
    # "Serial" is the Trax serial; a few device types leave it blank and only
    # fill "serial_number" (e.g. IMEI), so fall back to that.
    df["Device_Serial"] = df["Serial"].fillna(df["serial_number"])
    df["CompanyName"] = df["Company_Name"]
    df["account_id"] = df["Internal_crm_account_id"]
    df["account_name"] = df["Internal_account_name"]
    df["Zenduit_Data_Plan"] = pd.to_numeric(
        df["Data_Plan"],
        errors="coerce"
    ).fillna(0)
    # Where one SIM sits on several device rows, prefer an Active device,
    # then the highest data plan.
    df["_active"] = df["Status"].astype(str).str.strip().str.lower().eq("active")
    df = (
        df[df["ICCID_KEY"].notna()]
          .sort_values(["_active", "Zenduit_Data_Plan"], ascending=False)
          .drop_duplicates(subset=["ICCID_KEY"], keep="first")
    )
    return df[[
        "ICCID_KEY",
        "Zenduit_SIM",
        "Device_Serial",
        "Zenduit_Data_Plan",
        "CompanyName",
        "account_id",
        "account_name"
    ]]
def send_email(overconsumption_count, unmapped_count, excel_buffer, nce_failed_count=0, period=""):
    msg = EmailMessage()
    msg["Subject"] = "Monthly SIM Usage Audit – Overconsumption Report" + (
        f" (one-off, {period})" if IS_ONE_OFF else "")
    msg["From"] = EMAIL_SENDER
    msg["To"] = ", ".join(EMAIL_TO)
    msg.set_content(f"""
Hello Team,
Please find the monthly SIM usage audit report attached.
Usage period: {period}
Summary:
- Overconsumption SIMs: {overconsumption_count}
- ICCIDs not found in ZenduOne device list: {unmapped_count}
- SIMs where 1NCE usage could not be fetched: {nce_failed_count}
Regards,
Nandhiv
""")
    msg.add_attachment(
        excel_buffer.read(),
        maintype="application",
        subtype="vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        filename="final_overconsumption_report.xlsx"
    )
    raw = base64.urlsafe_b64encode(msg.as_bytes()).decode("ascii")
    access_token = get_gmail_access_token()
    r = requests.post(
        "https://gmail.googleapis.com/gmail/v1/users/me/messages/send",
        headers={
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json"
        },
        json={"raw": raw},
        timeout=120
    )
    if r.status_code != 200:
        raise RuntimeError(
            f"Gmail send failed | status={r.status_code} | response={r.text}"
        )
    print(f"📧 Email sent via Gmail API (message id: {r.json().get('id')})")
# ==========================================================
# MAIN
# ==========================================================
async def main():
    # Check Zoho Analytics first, so a token/scope problem fails in seconds, not after 12 minutes.
    print("🔹 Fetching Zenduit devices from Zoho Analytics...")
    za_token = get_access_token()
    df_z_devices = fetch_zenduit_devices(za_token)
    print(f"✅ Zenduit devices fetched: {len(df_z_devices)}")
    today = datetime.utcnow().date()
    start_dt = today - timedelta(days=31)
    end_dt = today - timedelta(days=1)
    if REPORT_START:
        start_dt = datetime.strptime(REPORT_START, "%Y-%m-%d").date()
        end_dt = datetime.strptime(REPORT_END, "%Y-%m-%d").date()
        if not start_dt <= end_dt < today:
            raise RuntimeError("The start date must be before the end date, and the end date must be in the past")
    print(f"📅 Usage period: {start_dt} to {end_dt}")
    print("🔹 Getting 1NCE token...")
    nce_token = get_1nce_token()
    print("🔹 Fetching all SIMs...")
    df_base = fetch_all_sims(nce_token)
    print(f"✅ Total SIMs fetched: {len(df_base)}")
    if ICCID_PREFIXES:
        df_base = df_base[df_base["ICCID"].fillna("").str.startswith(ICCID_PREFIXES)].reset_index(drop=True)
        print(f"✅ SIMs in this one-off run: {len(df_base)}")
        if df_base.empty:
            raise RuntimeError("No SIMs match the ICCID prefixes")
    print("🔹 Fetching 1NCE usage...")
    df_usage = await fetch_all_usage(nce_token, df_base["ICCID"].tolist(), start_dt, end_dt)
    df_base = df_base.merge(df_usage, on="ICCID", how="left")
    nce_failed = df_base["1NCE_fetch_status"].fillna("").str.startswith("failed")
    print(f"⚠️ 1NCE usage failed for {nce_failed.sum()} SIMs")
    if nce_failed.any():
        print(df_base.loc[nce_failed, "1NCE_fetch_status"].str[:200].value_counts().head(5).to_string())
    if nce_failed.mean() > MAX_NCE_FAILED_SHARE:
        raise RuntimeError(
            f"1NCE usage failed for {nce_failed.sum()} of {len(df_base)} SIMs — report not sent"
        )
    # Trax per-SIM usage (Zenduit_Usage_MB / Zenduit_BillingStatus) is no longer
    # in the report: the Analytics table has no MB usage for the T31-T1 window.
    # Matched on the first 19 digits of the ICCID (see _iccid_key).
    df_base["ICCID_KEY"] = df_base["ICCID"].map(_iccid_key)
    df_base = df_base.merge(df_z_devices, on="ICCID_KEY", how="left")
    print(f"✅ SIMs matched to a Zenduit device: {int(df_base['Zenduit_SIM'].notna().sum())} of {len(df_base)}")
    # account_id / account_name now come with the device row (Internal CRM
    # mapping in "Zenduit Devices"), not from Zoho CRM Subscriptions.
    # FIX: only fill usage with 0 where 1NCE actually answered; failed rows
    # are flagged rather than reported as 0 MB.
    nce_ok = ~df_base["1NCE_fetch_status"].fillna("").str.startswith("failed")
    df_base.loc[nce_ok, "1NCE_MB_T31_T1"] = df_base.loc[nce_ok, "1NCE_MB_T31_T1"].fillna(0)
    df_base["Zenduit_Data_Plan"] = df_base["Zenduit_Data_Plan"].fillna(0)
    df_base["Consumption"] = ""
    df_base.loc[
        df_base["1NCE_MB_T31_T1"] > df_base["Zenduit_Data_Plan"],
        "Consumption"
    ] = "Overconsumption"
    df_base.loc[df_base["1NCE_MB_T31_T1"].isna(), "Consumption"] = "1NCE usage fetch failed"
    device_keys = set(df_z_devices["ICCID_KEY"].dropna())
    df_no_customer_in_zenduone = df_base[
        df_base["ICCID"].notna() & ~df_base["ICCID_KEY"].isin(device_keys)
    ].drop(columns=["ICCID_KEY"])
    df_base = df_base.drop(columns=["ICCID_KEY"])
    df_base["account_key"] = df_base["account_id"].fillna(
        "UNMAPPED_" + df_base["ICCID"].fillna("")
    )
    df_account_summary = (
        df_base[df_base["account_id"].notna()]
        .groupby(["account_id", "account_name"], dropna=False)
        .agg(
            iccid_count=("ICCID", "nunique"),
            one_nce_usage_mb=("1NCE_MB_T31_T1", "sum")
        )
        .reset_index()
    )
    print("🔹 Writing Excel file...")
    excel_buffer = BytesIO()
    with pd.ExcelWriter(excel_buffer, engine="xlsxwriter") as writer:
        df_base.to_excel(writer, sheet_name="base_combined", index=False)
        df_no_customer_in_zenduone.to_excel(writer, sheet_name="no_customer_in_zenduone", index=False)
        df_account_summary.to_excel(writer, sheet_name="account_usage_summary", index=False)
    excel_buffer.seek(0)
    print("✅ DONE → Excel generated")
    overconsumption_count = (df_base["Consumption"] == "Overconsumption").sum()
    unmapped_iccid_count = df_no_customer_in_zenduone.shape[0]
    nce_failed_count = (df_base["Consumption"] == "1NCE usage fetch failed").sum()
    print(f"📊 Overconsumption count: {overconsumption_count}")
    print(f"📊 ICCIDs not in ZenduOne: {unmapped_iccid_count}")
    print(f"📊 1NCE usage fetch failed: {nce_failed_count}")
    print("🔹 Sending email...")
    send_email(
        overconsumption_count=overconsumption_count,
        unmapped_count=unmapped_iccid_count,
        excel_buffer=excel_buffer,
        nce_failed_count=nce_failed_count,
        period=f"{start_dt} to {end_dt}",
    )
# ==========================================================
if __name__ == "__main__":
    asyncio.run(main())
