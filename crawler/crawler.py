
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
sync_crisp_to_pg_v1.py
Comprehensive incremental sync from Crisp REST API (v1) into Postgres.

Coverage:
- Conversations (incl. pages, events, files, state, participants, block/verify status)
- Messages
- People (profiles, data, events, conversations, campaigns)
- Operators (list, last active), availability status & operator availabilities
- Helpdesk (locales, articles, categories, sections, redirections)
- Campaigns (list, tags, templates)
- Visitors (currently online, blocked counts & by rule)

Design goals:
- Safe incremental sync with per-table last-seen timestamp (ms) using MAX() from target tables.
- Pagination until empty (page starts at 1).
- Small safety window (5 seconds) to catch late-arriving updates.
- Robust upsert helpers with ON CONFLICT DO UPDATE.
- Avoid reserved keywords in column names (eg, use from_role instead of "from").
- Idempotent: can be run repeatedly.

Requires environment variables or inline constants for Crisp & Postgres.
"""

import os
import time
import json
import math
import logging
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union

import psycopg2
from psycopg2 import sql
import psycopg2.extras
import requests
import pprint

# ------------------------- CONFIG -------------------------

# CRISP
BASE_URL = "https://api.crisp.chat/v1"


account1 = {
    "CRISP_IDENTIFIER":     os.getenv("account1_CRISP_IDENTIFIER", ""),
    "CRISP_KEY":            os.getenv("account1_CRISP_KEY", ""),
    "WEBSITE_ID":           "your-account1-website-id-here",
    "APP_CRISP_IDENTIFIER": os.getenv("account1_APP_CRISP_IDENTIFIER", ""),
    "APP_CRISP_KEY":        os.getenv("account1_APP_CRISP_KEY", "")
}

account2 = {
    "CRISP_IDENTIFIER":     os.getenv("account2_CRISP_IDENTIFIER", ""),
    "CRISP_KEY":            os.getenv("account2_CRISP_KEY", ""),
    "WEBSITE_ID":           "your-account2-website-id-here",
    "APP_CRISP_IDENTIFIER": os.getenv("account2_APP_CRISP_IDENTIFIER", ""),
    "APP_CRISP_KEY":        os.getenv("account2_APP_CRISP_KEY", "")
}

CRISP_IDENTIFIER = ""
CRISP_KEY = ""
WEBSITE_ID = ""

# this is for the website endpoints - undocumented
APP_BASE_URL = "https://app.crisp.chat/api/v1"

# Of course, you can get the regular user tokens by accessing the dev tools 
# inside the same tab as your crisp inbox, then 
# go to the console and type localStorage.user_session . 
# 
# It will return an identifier and a token

APP_CRISP_IDENTIFIER= ""
APP_CRISP_KEY= ""

#-------------------------- parse command line arg -------------------------
import sys

# Check minimum argument count
if len(sys.argv) < 2 or sys.argv[1] not in ["account1", "account2"]:
    print("Usage: crawler.py [account1|account2] (init|incr)")
    exit(1)

# Get target
target = sys.argv[1]

# Get mode, default to 'incr' if not provided
mode = sys.argv[2] if len(sys.argv) > 2 else "incr"

# Validate mode
if mode not in ["init", "incr"]:
    print("Usage:   ")
    exit(1)

print(f"Target: {target}")
print(f"Mode: {mode}")

#-------------------------- choose config based on command line arg -------------------------

if target == "account1":
    CRISP_IDENTIFIER = account1["CRISP_IDENTIFIER"]
    CRISP_KEY = account1["CRISP_KEY"]
    WEBSITE_ID = account1["WEBSITE_ID"]
    APP_CRISP_IDENTIFIER = account1["APP_CRISP_IDENTIFIER"]
    APP_CRISP_KEY = account1["APP_CRISP_KEY"]
    print("Using account1 config")
else:
    CRISP_IDENTIFIER = account2["CRISP_IDENTIFIER"]
    CRISP_KEY = account2["CRISP_KEY"]
    WEBSITE_ID = account2["WEBSITE_ID"]
    APP_CRISP_IDENTIFIER = account2["APP_CRISP_IDENTIFIER"]
    APP_CRISP_KEY = account2["APP_CRISP_KEY"]
    print("Using account2 config")


# POSTGRES
PG_CONN = {
    'dbname':   os.getenv('PGDATABASE', 'crisp'),
    'user':     os.getenv('PGUSER', 'postgres'),
    'password': os.getenv('PGPASSWORD', ''),
    'host':     os.getenv('PGHOST', 'localhost'),
    'port':     int(os.getenv('PGPORT', '5432'))
}

# Tuning
REQUESTS_TIMEOUT = int(os.getenv("CRISP_TIMEOUT", "30"))
RATE_LIMIT_SLEEP = float(os.getenv("CRISP_RATE_LIMIT_SLEEP", "0.25"))  # seconds
INCREMENTAL_SAFETY_MS = int(os.getenv("CRISP_SAFETY_MS", "10000"))  #5000

SESSION = requests.Session()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)

# ------------------------- DB HELPERS -------------------------

def pg_conn():
    return psycopg2.connect(**PG_CONN)

def ensure_json(x):
    if x is None:
        return None
    if isinstance(x, (dict, list)):
        return json.dumps(x, ensure_ascii=False)
    return json.dumps(x, ensure_ascii=False)


def upsert(cur, table: str, conflict_cols: Iterable[str], row: Dict[str, Any]):
    conn, curs = cur
    cols = list(row.keys())

    # SQL-safe identifiers
    columns_sql = sql.SQL(", ").join([sql.Identifier(c) for c in cols])
    placeholders = sql.SQL(", ").join(sql.Placeholder() * len(cols))

    # Updates
    updates = sql.SQL(", ").join(
        sql.Composed([
            sql.Identifier(c), sql.SQL(" = EXCLUDED."), sql.Identifier(c)
        ])
        for c in cols if c not in conflict_cols
    )

    conflict = sql.SQL(", ").join([sql.Identifier(c) for c in conflict_cols])

    query = sql.SQL("""
        INSERT INTO {table} ({columns})
        VALUES ({values})
        ON CONFLICT ({conflict}) DO UPDATE SET {updates}
    """).format(
        table=sql.Identifier(table),
        columns=columns_sql,
        values=placeholders,
        conflict=conflict,
        updates=updates
    )

    curs.execute(query, [row[c] for c in cols])
    conn.commit()

def build_where_clause(filters: dict) -> tuple[str, tuple]:
    conditions = []
    values = []

    for key, val in filters.items():
        if val is None:
            conditions.append(f"{key} IS NULL")
        else:
            conditions.append(f"{key} = %s")
            values.append(val)

    where_clause = " AND ".join(conditions)
    return where_clause, tuple(values)


def get_max_timestamp(cur, table: str, column: str, where: str = "", params: tuple = ()) -> int:
    conn, curs = cur

    query = f"SELECT COALESCE(MAX({column}), 0) FROM {table} WHERE website_id = %s"
    if where:
        query += f" AND {where}"

    # Prepend website_id to the parameters
    curs.execute(query, (WEBSITE_ID,) + params)
    (val,) = curs.fetchone()
    return int(val or 0)


def to_iso_with_z(ms: int) -> str:
    # ms since epoch -> ISO 8601 with Z suffix
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

def now_ms() -> int:
    return int(datetime.now(tz=timezone.utc).timestamp() * 1000)

def with_safety(ms: int) -> int:
    if not ms:
        return 0
    return max(0, ms - INCREMENTAL_SAFETY_MS)

# ------------------------- HTTP HELPERS -------------------------

def crisp_get(path: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    url = f"{BASE_URL}{path}"
    HEADERS = {
        "X-Crisp-Tier": "plugin",
        "Content-Type": "application/json"
    }
    print(f'requesting {url}')
    resp = requests.get(
        url,
        params=params or {},
        headers=HEADERS,
        auth=(CRISP_IDENTIFIER, CRISP_KEY),
        timeout=REQUESTS_TIMEOUT,
    )
    if resp.status_code == 429:
        logging.warning("Rate limited by Crisp. Sleeping...")
        time.sleep(1.0)
        return crisp_get(path, params)

    if not resp.ok:
        print("Request error.")
        print(_build_curl_command(url, HEADERS, params))
        resp.raise_for_status()

    return resp.json()



def _build_curl_command(url: str, headers: Dict[str, str], params: Optional[Dict[str, Any]]) -> str:
    # Add query parameters to URL
    if params:
        from urllib.parse import urlencode
        url += '?' + urlencode(params)

    header_parts = [f"-H '{k}: {v}'" for k, v in headers.items()]
    auth_part = f"-u '{CRISP_IDENTIFIER}:{CRISP_KEY}'"
    return f"curl -X GET {auth_part} {' '.join(header_parts)} '{url}'"

def paged_get(path_tmpl: str, params: Optional[Dict[str, Any]] = None) -> Iterable[List[Any]]:
    """Yield 'data' lists from paginated Crisp endpoints. path_tmpl must end with /{page_number} if paging is used."""
    page = 1
    while True:
        path = path_tmpl.format(page_number=page)
        data = crisp_get(path, params=params).get("data", [])
        if not data:
            break
        yield data
        page += 1
        time.sleep(RATE_LIMIT_SLEEP)



# ---- undocumented (website) helper functions

#--------------------------------------------------------------------------------
#--------------------------------------------------------------------------------
def app_crisp_get(path: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    url = f"{APP_BASE_URL}{path}"
    HEADERS = {
        "X-Crisp-Tier": "user",
        "Content-Type": "application/json"
    }

    resp = requests.get(
        url,
        params=params or {},
        headers=HEADERS,
        auth=(APP_CRISP_IDENTIFIER, APP_CRISP_KEY),
        timeout=REQUESTS_TIMEOUT,
    )
    if resp.status_code == 429:
        logging.warning("Rate limited by Crisp. Sleeping...")
        time.sleep(1.0)
        return app_crisp_get(path, params)

    if not resp.ok:
        print("Request error.")
        #print(_build_curl_command(url, HEADERS, params))
        resp.raise_for_status()

    return resp.json()

def app_crisp_post(path: str, body: dict) -> dict:
    url = f"{APP_BASE_URL}{path}"
    HEADERS = {"X-Crisp-Tier": "user","Content-Type":"application/json"}
    resp = requests.post(
        url,
        headers=HEADERS,
        auth=(APP_CRISP_IDENTIFIER, APP_CRISP_KEY),
        timeout=REQUESTS_TIMEOUT,
        data=json.dumps(body)
    )
    if resp.status_code == 429:
        logging.warning("Rate limited by Crisp. Sleeping…")
        time.sleep(1.0)
        return app_crisp_post(path, body)
    if not resp.ok:
        resp.raise_for_status()
    return resp.json()


def app_paged_get(path_tmpl: str, params: Optional[Dict[str, Any]] = None) -> Iterable[List[Any]]:
    """Yield 'data' lists from paginated Crisp endpoints. path_tmpl must end with /{page_number} if paging is used."""
    page = 1
    while True:
        path = path_tmpl.format(page_number=page)
        data = app_crisp_get(path, params=params).get("data", [])
        if not data:
            break
        yield data
        page += 1
        time.sleep(RATE_LIMIT_SLEEP)






# ------------------------- UPSERT FUNCTIONS -------------------------
def upsert_inbox(cur, conv: Dict[str, Any]):
    row = {
        "name": conv.get("name"),
        "inbox_id": conv.get("inbox_id"),
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_inboxes", ["inbox_id"], row)


#already contains website_id
def upsert_conversation(cur, conv: Dict[str, Any]):
    row = {
        "session_id": conv.get("session_id"),
        "inbox_id": conv.get("inbox_id"),
        "created_at": conv.get("created_at") or 0,
        "updated_at": conv.get("updated_at") or 0,
        "last_message_timestamp": conv.get("last_message_timestamp") or 0, # always 0 - eliminate
        "state": conv.get("state"),
        "blocked": bool(conv.get("blocked")) if conv.get("blocked") is not None else None,
        "verified": bool(conv.get("verified")) if conv.get("verified") is not None else None, # always None - eliminate
        "mentions": ensure_json(conv.get("mentions")),
        "metadata": ensure_json(conv.get("meta")),
        "participants": ensure_json(conv.get("participants")),
        "routing": ensure_json(conv.get("routing")), # always None - eliminate
        "tags": ensure_json(conv.get("tags")), # always Null - eliminate
        "topic": conv.get("topic"),
        "transcript": ensure_json(conv.get("transcript")), # always Null - eliminate
        "website_id": conv.get("website_id"),
        "data": ensure_json(conv),
    }
    upsert(cur, "crisp_conversations", ["session_id"], row)

#website_id via session_id -> crisp_conversations.session_id
def upsert_message(cur, msg: Dict[str, Any], session_id: str):
    # Crisp "fingerprint" is unique for messages
    row = {
        "fingerprint": msg.get("fingerprint"),
        "session_id": session_id,
        "timestamp": msg.get("timestamp") or 0,
        "from_role": msg.get("from"),  # renaming reserved keyword in DB
        "origin": msg.get("origin"),
        "type": msg.get("type"),
        "content": ensure_json(msg.get("content")),  # raw content object
        "text": msg.get("text"),
        "file": ensure_json(msg.get("file")),
        "url": msg.get("url"),
        "user": ensure_json(msg.get("user")),
        "mentions": ensure_json(msg.get("mentions")),
    }
    upsert(cur, "crisp_messages", ["fingerprint"], row)

#website_id via session_id -> crisp_conversations.session_id
def upsert_page(cur, page_item: Dict[str, Any], session_id: str):
    row = {
        "session_id": session_id,
        "timestamp": page_item.get("timestamp") or 0,
        "page_title": page_item.get("page_title"),
        "page_url": page_item.get("page_url"),
        "referrer": page_item.get("referrer"),
        "ip": page_item.get("ip"),
        "country": page_item.get("country"),
        "city": page_item.get("city"),
        "device": page_item.get("device"),
        "browser": page_item.get("browser"),
        "os": page_item.get("os"),
        "segments": ensure_json(page_item.get("segments")),
        "data": ensure_json(page_item.get("data")),
    }
    upsert(cur, "crisp_conversation_pages", ["session_id", "timestamp"], row)

#website_id via session_id -> crisp_conversations.session_id
def upsert_event(cur, event_item: Dict[str, Any], session_id: str):
    # event timestamp is unique per session
    row = {
        "session_id": session_id,
        "timestamp": event_item.get("timestamp") or 0,
        "text": event_item.get("text"),
        "data": ensure_json(event_item.get("data")),
        "color": event_item.get("color"),
    }
    upsert(cur, "crisp_conversation_events", ["session_id", "timestamp"], row)

#website_id via session_id -> crisp_conversations.session_id
def upsert_file(cur, file_item: Dict[str, Any], session_id: str):
    # file url may be unique; combine with session
    row = {
        "session_id": session_id,
        "name": file_item.get("name"),
        "type": file_item.get("type"),
        "url": file_item.get("url"),
        "created_at": file_item.get("created_at") or 0,
    }
    upsert(cur, "crisp_conversation_files", ["session_id", "url"], row)

#added website_id
def upsert_people_profile(cur, p: Dict[str, Any]):
    person = p.get("person") or {}
    company = p.get("company") or {}
    row = {
        "people_id": p.get("people_id"),
        "email": p.get("email"),
        "nickname": person.get("nickname"),
        "first_name": person.get("first_name"),
        "last_name": person.get("last_name"),
        "avatar": person.get("avatar"),
        "phone": person.get("phone"),
        "gender": person.get("gender"),
        "address": ensure_json(person.get("address")),
        "timezone": person.get("timezone"),
        "locale": person.get("locale"),
        "company_name": company.get("name"),
        "company_url": company.get("url"),
        "company_description": company.get("description"),
        "company_employees": company.get("metrics", {}).get("employees") if company.get("metrics") else None,
        "company_market_cap": company.get("metrics", {}).get("market_cap") if company.get("metrics") else None,
        "company_arr": company.get("metrics", {}).get("arr") if company.get("metrics") else None,
        "company_raised": company.get("metrics", {}).get("raised") if company.get("metrics") else None,
        "company_tags": ensure_json(company.get("tags")),
        "segments": ensure_json(p.get("segments")),
        "notepad": p.get("notepad"),
        "active_now": (p.get("active") or {}).get("now"),
        "active_last": (p.get("active") or {}).get("last"),
        "score": p.get("score"),
        "created_at": p.get("created_at") or 0,
        "updated_at": p.get("updated_at") or 0,
        "tags": ensure_json(p.get("tags")),  # alias (some payloads include top-level tags)
        "data": ensure_json(p.get("data")),  # if provided by list endpoints
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_people_profiles", ["people_id"], row)

#added website_id
def upsert_people_event(cur, people_id: str, ev: Dict[str, Any]):
    row = {
        "people_id": people_id,
        "timestamp": ev.get("timestamp") or 0,
        "text": ev.get("text"),
        "data": ensure_json(ev.get("data")),
        "color": ev.get("color"),
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_people_events", ["people_id", "timestamp"], row)

#added website_id
def upsert_people_data(cur, people_id: str, data_obj: Dict[str, Any]):
    row = {
        "people_id": people_id,
        "data": ensure_json(data_obj.get("data") if "data" in data_obj else data_obj),
        "fetched_at": now_ms(),
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_people_data", ["people_id"], row)

#added website_id
def upsert_people_campaign(cur, people_id: str, camp: Dict[str, Any]):
    row = {
        "people_id": people_id,
        "campaign_id": camp.get("campaign_id"),
        "type": camp.get("type"),
        "name": camp.get("name"),
        "created_at": camp.get("created_at") or 0,
        "updated_at": camp.get("updated_at") or 0,
        "dispatched_at": camp.get("dispatched_at") or 0,
        "occurred_at": camp.get("occurred_at") or 0,
        "statistics": ensure_json(camp.get("statistics")),
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_people_campaigns", ["people_id", "campaign_id", "occurred_at"], row)

#added website_id
def upsert_operator(cur, op: Dict[str, Any]):
    details = op.get("details") or {}
    row = {
        "user_id": op.get("user_id"),
        "type": op.get("type"),
        "email": details.get("email"),
        "nickname": details.get("nickname"),
        "avatar": details.get("avatar"),
        "role": details.get("role"),
        "created_at": details.get("created_at") or 0,
        "updated_at": details.get("updated_at") or 0,
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_operators", ["user_id"], row)

#website_id via user_id -> crisp_operators.user_id
def upsert_operator_active(cur, item: Dict[str, Any]):
    row = {
        "user_id": item.get("user_id"),
        "avatar": item.get("avatar"),
        "nickname": item.get("nickname"),
        "timestamp": item.get("timestamp") or 0,
    }
    upsert(cur, "crisp_operators_last_active", ["user_id"], row)

#website_id via user_id -> crisp_operators.user_id
def upsert_operator_availability(cur, item: Dict[str, Any]):
    row = {
        "user_id": item.get("user_id"),
        "type": item.get("type"),
        "time": ensure_json(item.get("time")),
        "fetched_at": now_ms(),
    }
    upsert(cur, "crisp_operator_availabilities", ["user_id"], row)

def upsert_availability_status(cur, status: Dict[str, Any]):
    row = {
        "website_id": WEBSITE_ID,
        "status": status.get("status"),
        "fetched_at": now_ms(),
    }
    upsert(cur, "crisp_availability_status", ["website_id"], row)

#added website_id
def upsert_helpdesk_locale(cur, loc: Dict[str, Any]):
    row = {
        "locale_id": loc.get("locale_id"),
        "locale": loc.get("locale"),
        "url": loc.get("url"),
        "articles": loc.get("articles"),
        "categories": loc.get("categories"),
        "created_at": loc.get("created_at") or 0,
        "updated_at": loc.get("updated_at") or 0,
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_helpdesk_locales", ["locale_id"], row)

#added website_id
def upsert_helpdesk_article(cur, article: Dict[str, Any], locale: str):
    row = {
        "article_id": article.get("article_id"),
        "locale": locale,
        "title": article.get("title"),
        "status": article.get("status"),
        "visibility": article.get("visibility"),
        "category_id": article.get("category_id"),
        "section_id": article.get("section_id"),
        "author": article.get("author"),
        "visits": article.get("visits"),
        "updated_at": article.get("updated_at") or 0,
        "created_at": article.get("created_at") or 0,
        "url": article.get("url"),
        "content": article.get("content"),  # only included on some endpoints
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_helpdesk_articles", ["article_id", "locale"], row)

#added website_id
def upsert_helpdesk_category(cur, cat: Dict[str, Any], locale: str):
    row = {
        "category_id": cat.get("category_id"),
        "locale": locale,
        "name": cat.get("name"),
        "description": cat.get("description"),
        "order": cat.get("order"),
        "created_at": cat.get("created_at") or 0,
        "updated_at": cat.get("updated_at") or 0,
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_helpdesk_categories", ["category_id", "locale"], row)

#added website_id
def upsert_helpdesk_section(cur, sec: Dict[str, Any], locale: str, category_id: str):
    row = {
        "section_id": sec.get("section_id"),
        "category_id": category_id,
        "locale": locale,
        "name": sec.get("name"),
        "order": sec.get("order"),
        "created_at": sec.get("created_at") or 0,
        "updated_at": sec.get("updated_at") or 0,
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_helpdesk_sections", ["section_id", "category_id", "locale"], row)

#added website_id
def upsert_helpdesk_redirection(cur, red: Dict[str, Any]):
    row = {
        "redirection_id": red.get("redirection_id"),
        "path": red.get("path"),
        "target": red.get("target"),
        "created_at": red.get("created_at") or 0,
        "updated_at": red.get("updated_at") or 0,
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_helpdesk_redirections", ["redirection_id"], row)

#added website_id
def upsert_campaign(cur, c: Dict[str, Any]):
    row = {
        "campaign_id": c.get("campaign_id"),
        "type": c.get("type"),
        "format": c.get("format"),
        "name": c.get("name"),
        "subject": c.get("subject"),
        "tag": c.get("tag"),
        "ready": c.get("ready"),
        "dispatched": c.get("dispatched"),
        "running": c.get("running"),
        "progress": c.get("progress"),
        "targets": c.get("targets"),
        "reached": c.get("reached"),
        "created_at": c.get("created_at") or 0,
        "updated_at": c.get("updated_at") or 0,
        "dispatched_at": c.get("dispatched_at") or 0,
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_campaigns", ["campaign_id"], row)

#not sure... !
def upsert_campaign_tag(cur, tag: str):
    row = {"tag": tag}
    upsert(cur, "crisp_campaign_tags", ["tag"], row)

#added website_id
def upsert_campaign_template(cur, t: Dict[str, Any]):
    row = {
        "template_id": t.get("template_id"),
        "type": t.get("type"),
        "name": t.get("name"),
        "format": t.get("format"),
        "content": t.get("content"),
        "created_at": t.get("created_at") or 0,
        "updated_at": t.get("updated_at") or 0,
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_campaign_templates", ["template_id"], row)

#added website_id
def upsert_visitor(cur, v: Dict[str, Any]):
    row = {
        "session_id": v.get("session_id"),
        "inbox_id": v.get("inbox_id"),
        "nickname": v.get("nickname"),
        "email": v.get("email"),
        "country": v.get("country"),
        "city": v.get("city"),
        "ip": v.get("ip"),
        "browser": v.get("browser"),
        "os": v.get("os"),
        "device": v.get("device"),
        "page": v.get("page"),
        "timestamp": v.get("timestamp") or 0,
        "website_id": WEBSITE_ID,
    }
    upsert(cur, "crisp_visitors", ["session_id"], row)

def upsert_blocked_visitors_count(cur, item: Dict[str, Any]):
    row = {
        "rule": item.get("rule"),
        "blocked": item.get("blocked"),
        "fetched_at": now_ms(),
    }
    upsert(cur, "crisp_visitors_blocked_counts", ["rule"], row)

def upsert_blocked_visitors_in_rule(cur, rule: str, value: int):
    row = {
        "rule": rule,
        "blocked": value,
        "fetched_at": now_ms(),
    }
    upsert(cur, "crisp_visitors_blocked_rule", ["rule"], row)

def upsert_metric(cur, resp: Dict[str, Any]):
    row = {
        "session_id": resp.get("session_id"),
        "exchange_id": resp.get("exchange_id"),
        "first_user_ts": resp.get("first_user_ts"),
        "user_fp": resp.get("user_fp"),
        "operator_fp": resp.get("operator_fp"),
        "response_time": resp.get("response_time"),
        "handle_time": resp.get("handle_time"),
        "user_id": resp.get("user_id"),
        "resolved": resp.get("resolved"),
    }
    upsert(cur, "crisp_metrics", ["session_id", "exchange_id"], row)

# ------------------------- FETCHERS -------------------------

def fetch_conversations_and_children():
    with pg_conn() as conn, conn.cursor() as curs:
        cur = (conn, curs)  # pack into one tuple
        curs.execute("SET search_path TO public;")

        for item in get_inboxes():
            inbox_name = item["name"]
            inbox_id = item["inbox_id"]
            #if inbox_name != "QA":  ## @@@
            #    continue            ## @@@

            logging.info("=======>>> Syncing conversations for inbox %s with id %s", inbox_name, inbox_id)

            params = {}
            # Apple@crisp.support
            # If you set order_date_updated=1, the conversations will be sorted in ascending order.
            ### params["order_date_updated"] = 1    # descending order 
            params["order_date_updated"] = 0        # ascending order 
            
            # Conversations
            if inbox_id:
                params["filter_inbox_id"] = inbox_id

            start_ms = 0 # use this for full sync
            if mode=='incr':
                where_clause, where_params = build_where_clause({"inbox_id": inbox_id})
                max_updated = get_max_timestamp(cur, "crisp_conversations", "updated_at", where_clause, where_params)
                start_ms = with_safety(max_updated) # use this for incremental sync

            if start_ms > 0:
                print(f"start_ms: {start_ms}")
                params["filter_date_start"] = to_iso_with_z(start_ms)

            logging.info("Syncing conversations since %s", to_iso_with_z(start_ms) if start_ms else "beginning")
            print(f"params: {params}")
            conv_num = 0 #@@
            for data in paged_get(f"/website/{WEBSITE_ID}/conversations/{{page_number}}", params=params):
                for conv in data:
                    conv_num = conv_num +1  #@@
                    print(f"upsert conversation #{conv_num}") #@@
                    upsert_conversation(cur, conv)

                    session_id = conv.get("session_id")
                    if not session_id:
                        print("empty session_id, skipping")
                        continue

                    # Messages
                    for msgs in paged_get(f"/website/{WEBSITE_ID}/conversation/{session_id}/messages/{{page_number}}"):
                        for msg in msgs:
                            upsert_message(cur, msg, session_id)
                    messages = crisp_get(f"/website/{WEBSITE_ID}/conversation/{session_id}/messages").get("data", [])
                    for msg in messages:
                        upsert_message(cur, msg, session_id)

                    # Pages
                    for pages in paged_get(f"/website/{WEBSITE_ID}/conversation/{session_id}/pages/{{page_number}}"):
                        print(f"pages: {pages}")
                        for p in pages:
                            upsert_page(cur, p, session_id)

                    ####
    
                    # Events
                    for events in paged_get(f"/website/{WEBSITE_ID}/conversation/{session_id}/events/{{page_number}}"):
                        for e in events:
                            upsert_event(cur, e, session_id)

                    # Files (extracted from messages)
                    for files in paged_get(f"/website/{WEBSITE_ID}/conversation/{session_id}/files/{{page_number}}"):
                        for f in files:
                            upsert_file(cur, f, session_id)

    

def fetch_people():
    with pg_conn() as conn, conn.cursor() as curs:
        cur = (conn, curs)  # pack into one tuple
        max_updated = get_max_timestamp(cur, "crisp_people_profiles", "updated_at")
        start_ms = with_safety(max_updated)
        params = {}
        # Apple@crisp.support
        # If you set order_date_updated=1, the conversations will be sorted in ascending order.
        params["order_date_updated"] = 1

        if start_ms > 0:
            params["filter_date_start"] = to_iso_with_z(start_ms)

        logging.info("Syncing people profiles since %s", to_iso_with_z(start_ms) if start_ms else "beginning")
        for items in paged_get(f"/website/{WEBSITE_ID}/people/profiles/{{page_number}}", params=params):
            for p in items:
                upsert_people_profile(cur, p)

                people_id = p.get("people_id") or p.get("email") or None
                if not people_id:
                    continue

                # Data
                try:
                    data_obj = crisp_get(f"/website/{WEBSITE_ID}/people/data/{people_id}").get("data", {})
                    upsert_people_data(cur, people_id, {"data": data_obj})
                except requests.HTTPError as e:
                    logging.warning("people data fetch failed for %s: %s", people_id, e)

                # Events
                for evs in paged_get(f"/website/{WEBSITE_ID}/people/events/{people_id}/list/{{page_number}}"):
                    for ev in evs:
                        upsert_people_event(cur, people_id, ev)

                # People-linked campaigns
                for camps in paged_get(f"/website/{WEBSITE_ID}/people/campaigns/{people_id}/list/{{page_number}}"):
                    for camp in camps:
                        upsert_people_campaign(cur, people_id, camp)

def fetch_operators_and_availability():
    with pg_conn() as conn, conn.cursor() as curs:
        cur = (conn, curs)  # pack into one tuple
        # Operators list
        ops = crisp_get(f"/website/{WEBSITE_ID}/operators/list").get("data", [])
        for op in ops:
            upsert_operator(cur, op)

        # Last active
        last_active = crisp_get(f"/website/{WEBSITE_ID}/operators/active").get("data", [])
        for item in last_active:
            upsert_operator_active(cur, item)

        # Availability status & per-operator availability
        status = crisp_get(f"/website/{WEBSITE_ID}/availability/status").get("data", {})
        upsert_availability_status(cur, status)

        for items in paged_get(f"/website/{WEBSITE_ID}/availability/operators"):
            for av in items:
                upsert_operator_availability(cur, av)

def fetch_helpdesk():
    with pg_conn() as conn, conn.cursor() as curs:
        cur = (conn, curs)  # pack into one tuple

        # Locales
        for locales in paged_get(f"/website/{WEBSITE_ID}/helpdesk/locales/{{page_number}}"):
            for loc in locales:
                upsert_helpdesk_locale(cur, loc)
                locale_code = loc.get("locale")

                # Categories
                for cats in paged_get(f"/website/{WEBSITE_ID}/helpdesk/locale/{locale_code}/categories/{{page_number}}"):
                    for cat in cats:
                        upsert_helpdesk_category(cur, cat, locale_code)

                        # Sections within category
                        category_id = cat.get("category_id")
                        for secs in paged_get(f"/website/{WEBSITE_ID}/helpdesk/locale/{locale_code}/category/{category_id}/sections/{{page_number}}"):
                            for sec in secs:
                                upsert_helpdesk_section(cur, sec, locale_code, category_id)

                # Articles (with incremental window if available)
                max_updated = get_max_timestamp(cur, "crisp_helpdesk_articles", "updated_at")
                start_ms = with_safety(max_updated)
                params = {}
                if start_ms > 0:
                    params["filter_date_start"] = to_iso_with_z(start_ms)

                for arts in paged_get(f"/website/{WEBSITE_ID}/helpdesk/locale/{locale_code}/articles/{{page_number}}", params=params):
                    for art in arts:
                        upsert_helpdesk_article(cur, art, locale_code)

def fetch_campaigns():
    with pg_conn() as conn, conn.cursor() as curs:
        cur = (conn, curs)  # pack into one tuple

        # Campaigns (list)
        for items in paged_get(f"/website/{WEBSITE_ID}/campaigns/list/{{page_number}}"):
            for c in items:
                upsert_campaign(cur, c)

        # Tags
        tags = crisp_get(f"/website/{WEBSITE_ID}/campaigns/tags").get("data", [])
        for t in tags:
            upsert_campaign_tag(cur, t)

        # Templates
        for temps in paged_get(f"/website/{WEBSITE_ID}/campaigns/templates/{{page_number}}"):
            for t in temps:
                upsert_campaign_template(cur, t)

def fetch_visitors():
    with pg_conn() as conn, conn.cursor() as curs:
        cur = (conn, curs)  # pack into one tuple
        # Online visitors
        for items in paged_get(f"/website/{WEBSITE_ID}/visitors/list/{{page_number}}"):
            for v in items:
                upsert_visitor(cur, v)

        # Blocked counts (by rule list)
        by_rules = crisp_get(f"/website/{WEBSITE_ID}/visitors/blocked").get("data", [])
        for item in by_rules:
            upsert_blocked_visitors_count(cur, item)
            # Count per rule
            rule = item.get("rule")
            if rule:
                r = crisp_get(f"/website/{WEBSITE_ID}/visitors/blocked/{rule}").get("data", {})
                upsert_blocked_visitors_in_rule(cur, rule, r.get("blocked", 0))

# -- get list of inboxes (master and subinboxes)

def get_inboxes():
    with pg_conn() as conn, conn.cursor() as curs:
        cur = (conn, curs)  # pack into one tuple

        inboxes_lst = [{'name': 'Master_Inbox', 'inbox_id': None}]

        for inboxes in app_paged_get(f"/website/{WEBSITE_ID}/inboxes/list/{{page_number}}"):
            for inbox in inboxes:
                upsert_inbox(cur,inbox)
                inbox_name = inbox.get("name")
                inbox_id = inbox.get("inbox_id")
                inboxes_lst.append({'name': inbox_name, 'inbox_id': inbox_id})

    return inboxes_lst

##--- calculate metrics

# An exchange begins with a user message.
# 
# Multiple user/operator messages may occur within the same exchange.
# 
# The exchange only ends when a state:resolved event occurs.
# 
# A new exchange ID is only assigned after a resolved.

def calculate_metrics(messages):

    exchange_ids = {}       # Tracks current exchange ID per session
    first_user_msg = {}     # Tracks first user message in the current exchange
    in_exchange = {}        # Tracks if we are inside an exchange
    pending_inserts = {}    # Stores exchange data waiting for handle_time
    to_insert = []

    for msg in messages:
        session_id = msg['session_id']
        print(f"Processing message in session {session_id}")
        ts = msg['timestamp']
        role = msg['from']   # column is 'from_role' in DB
        fingerprint = msg['fingerprint']
        
        user = msg['user'] if msg['user'] else {}
        user_id = user.get('user_id')

        msg_type = msg['type']
        content = msg['content']  # jsonb

        # Init tracking for new session
        if session_id not in exchange_ids:
            exchange_ids[session_id] = 1
            in_exchange[session_id] = False

        exchange_id = exchange_ids[session_id]

        # End of exchange: state:resolved
        if msg_type == 'event' and content and content.get('namespace') == 'state:resolved':
            if session_id in pending_inserts:
                handle_time = ts - pending_inserts[session_id]['first_user_ts']
                
                pending = pending_inserts.pop(session_id)
                pending['handle_time'] = handle_time
                pending['resolved'] = True
                to_insert.append(pending)

            in_exchange[session_id] = False
            first_user_msg.pop(session_id, None)
            exchange_ids[session_id] += 1
            continue

        # Skip operator join events
        if msg_type == 'event' and content and content.get('namespace') == 'participant:added':
            continue

        # User message
        if role == 'user':
            if not in_exchange[session_id]:
                first_user_msg[session_id] = {
                    'exchange_id': exchange_id,
                    'fingerprint': fingerprint,
                    'timestamp': ts,
                    'user_id': user_id,
                }
                in_exchange[session_id] = True

        # Operator reply
        elif role == 'operator':
            if session_id in first_user_msg:
                user_data = first_user_msg.pop(session_id)
                response_time = ts - user_data['timestamp']

                pending_inserts[session_id] = {
                    'session_id': session_id,
                    'exchange_id': user_data['exchange_id'],
                    'user_fp': user_data['fingerprint'],
                    'operator_fp': fingerprint,
                    'response_time': response_time,
                    'user_id': user_id,
                    'first_user_ts': user_data['timestamp'],
                    'handle_time': None,
                    'resolved': False,  # default
                }

    # Handle remaining unresolved exchanges
    for session_id, pending in pending_inserts.items():
        print(f"Unresolved exchange in session {session_id}")
        to_insert.append(pending)  # leave handle_time = None, resolved = False

    return to_insert


# ------------------------- MAIN -------------------------

def main():
    required = [BASE_URL, WEBSITE_ID, CRISP_IDENTIFIER, CRISP_KEY]
    if not all(required):
        raise SystemExit("Missing required configuration (CRISP/PG). Set env vars accordingly.")

    logging.info("Starting Crisp -> Postgres sync")


    fetch_conversations_and_children()
    fetch_people()
    fetch_operators_and_availability()
    fetch_helpdesk()
    fetch_campaigns()
    fetch_visitors()
    logging.info("Done.")

if __name__ == "__main__":
    main()
