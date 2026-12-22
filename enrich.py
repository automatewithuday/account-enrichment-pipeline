"""Lean account enrichment: CSV of domains + target titles -> accounts.csv + people.csv.

Nine steps per domain, ten with --mobile (mail routing, company record, funding fallback, LinkedIn URL, tech stack, job postings, titles,
people, verified email, mobile). Every paid step is one treg catalog call (REST with TREG_API_KEY, else the logged-in `treg` CLI); mail
routing stays local DNS. Every call is cached in .cache/calls.jsonl keyed by (backend, endpoint, payload) with its real charge; reruns cost
nothing. With database keys in .env every run also upserts companies / people / raw_responses (see schema.sql).
"""
import argparse
import csv
import re
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
from dotenv import load_dotenv

load_dotenv()
TREG_KEY = os.getenv("TREG_API_KEY")
TREG_URL = "https://treg.to/call/"
DEBUG = os.getenv("DEBUG") == "1"
SB_URL = os.getenv("SUPABASE_URL", "").rstrip("/")
SB_KEY = os.getenv("SUPABASE_SERVICE_KEY")
GATEWAY_MAP = json.loads((Path(__file__).parent / "gateway-map.json").read_text())  # MX suffixes -> security gateway / mailbox provider
LI_COMPANY = re.compile(r"https?://(?:[a-z]{2,3}\.)?linkedin\.com/company/([A-Za-z0-9._%-]+)", re.I)
# X-Treg-Route-Max-Cost per call in USD: treg refuses (402, nothing charged) before asking a provider that would cost more.
TREG_COST = {"treg.companies.enrich": 0.05, "aviato.companies.funding_rounds": 0.02, "tomba.companies.tech_stack": 0.02,
             "treg.companies.jobs": 0.05, "treg.people.search": 0.05, "treg.people.email.find": 0.05, "treg.people.phone.find": 0.50}
FREE_COST = 0.001  # --free-only: the ceiling that lets a call through only while treg's daily free allowance covers it
FREE_IDS = {"treg.companies.enrich", "treg.people.search", "treg.people.email.find"}  # the routed ids with a daily free allowance (30/day each)
CACHE_PATH = Path(".cache/calls.jsonl")
CACHE: dict[str, dict] = {}
SPENT: list[tuple[str, float, bool, float]] = []  # (backend, amount, from_cache, fetched_at epoch)
RAW: list[dict] = []  # every non-error response this run, in raw_responses row shape; cache hits included so a rerun backfills the DB
CUR_DOMAIN = None  # ponytail: single-threaded global so cached() can stamp RAW rows with the domain being enriched
MAX_AGE_DAYS = None  # --max-age: cached responses older than this are re-fetched (and re-billed)
MAX_SPEND = None  # --max-spend: live treg calls stop (with a miss reason) once this run has spent it
FREE_ONLY = False  # --free-only: ':free' routed ids and a $0.001 ceiling on every call
JOBS_MAX = 25  # postings per company; jobs_total is treg's own count, else the fetched count (integer, schema column)
RUN_ID = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
STALE_TECH_DAYS = 180  # ponytail: a technology last detected before this goes to tech_stale; tune once scoring says what "current" means
DRY = False
PLANNED: list[str] = []

ACCOUNT_COLS = [
    "domain", "company_source", "company_name", "linkedin_url", "linkedin_url_source", "website", "tagline", "description", "industry", "specialities", "categories", "company_type",
    "employee_count", "employee_count_range", "headcount_growth_6m_pct", "headcount_growth_12m_pct",
    "hq", "country", "founded_year", "revenue_estimate_low_usd", "revenue_estimate_high_usd", "linkedin_followers", "company_miss_reason", "linkedin_miss_reason",
    "seg_vendor", "mailbox_provider", "mx_hosts", "seg_miss_reason",
    "funding_total_usd", "last_round_type", "last_round_amount_usd", "last_round_date", "investors", "funding_source", "funding_miss_reason",
    "tech_stack", "tech_stale", "tech_last_detected", "tech_source", "tech_miss_reason", "jobs_total", "jobs_newest_posted", "job_titles", "jobs_miss_reason",
    "titles_at_company", "titles_miss_reason", "title_matches", "people_miss_reason", "data_as_of", "treg_usd",
]
PEOPLE_COLS = ["domain", "company_name", "first_name", "last_name", "title", "linkedin_url", "source",
               "email", "email_status", "email_catch_all", "email_domain", "mx_provider", "mx_security_gateway", "mx_gateway_type", "email_verified_at", "email_miss_reason",
               "mobile", "mobile_cc", "mobile_status", "mobile_source", "do_not_contact", "mobile_miss_reason"]


def log(*a):
    if DEBUG:
        print(*a, file=sys.stderr)


def norm_domain(s):
    s = (s or "").strip().lower()
    for p in ("https://", "http://"):
        s = s.removeprefix(p)
    return s.removeprefix("www.").split("/")[0].split("?")[0]


def match_titles(title, wanted):
    t = (title or "").lower()
    return any(w.lower() in t for w in wanted)


def get(obj, *paths):
    """First non-empty value at any dotted path."""
    for path in paths:
        cur = obj
        for part in path.split("."):
            cur = cur.get(part) if isinstance(cur, dict) else None
            if cur is None:
                break
        if cur not in (None, "", [], {}):
            return cur
    return None


def rows_of(raw, *keys):
    """Find the list of rows in a provider payload of unknown nesting."""
    if isinstance(raw, list):
        return raw
    if isinstance(raw, dict):
        for k in keys + ("rows", "companies", "leads", "titles", "data", "output", "results", "items", "result"):
            v = raw.get(k)
            if isinstance(v, list):
                return v
            if isinstance(v, dict) and (inner := rows_of(v, *keys)):
                return inner
    return []


def load_cache():
    if CACHE_PATH.exists():
        bad = 0
        for line in CACHE_PATH.read_text().splitlines():
            if line.strip():
                try:
                    rec = json.loads(line)
                    CACHE[rec["key"]] = rec
                except (ValueError, KeyError):  # ponytail: a crash mid-append leaves a truncated tail; skip it, the call just re-runs
                    bad += 1
        if bad:
            print(f"cache: skipped {bad} unreadable line(s) in {CACHE_PATH}", file=sys.stderr)


def cached(backend, ident, payload, fn):
    key = hashlib.sha256(f"{backend}|{ident}|{json.dumps(payload, sort_keys=True, separators=(',', ':'))}".encode()).hexdigest()
    rec = CACHE.get(key)
    if rec and (MAX_AGE_DAYS is None or time.time() - rec.get("ts", 0) < MAX_AGE_DAYS * 86400):
        SPENT.append((backend, rec["cost"], True, rec.get("ts", 0)))
        RAW.append({"cache_key": key, "domain": CUR_DOMAIN, "backend": backend, "tool": ident, "payload": payload, "response": rec["resp"],
                    "cost": rec["cost"], "fetched_at": iso(rec.get("ts", 0)), "from_cache": True})
        return rec["resp"]
    if DRY:
        PLANNED.append(f"{backend}:{ident}")
        return {"error": "dry_run"}
    resp = fn(key)
    cost = float(resp.pop("_cost", 0.0))
    SPENT.append((backend, cost, False, 0 if "error" in resp else time.time()))  # a failed attempt never moves data_as_of / last_enriched_at
    if "error" not in resp:  # errors are never cached, so a refused or failed call just reruns
        rec = {"key": key, "backend": backend, "id": ident, "resp": resp, "cost": cost, "ts": time.time()}
        CACHE_PATH.parent.mkdir(exist_ok=True)
        with CACHE_PATH.open("a") as f:
            f.write(json.dumps(rec) + "\n")
        CACHE[key] = rec
        RAW.append({"cache_key": key, "domain": CUR_DOMAIN, "backend": backend, "tool": ident, "payload": payload, "response": resp,
                    "cost": cost, "fetched_at": iso(rec["ts"]), "from_cache": False})
    return resp


def iso(ts):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts)) if ts else None


def db_upsert(table, rows, on_conflict):
    """Postgres REST upsert in chunks of 500; never raises, returns rows written. No-op without keys."""
    if not (SB_URL and SB_KEY and rows):
        return 0
    n = 0
    for i in range(0, len(rows), 500):
        chunk = rows[i:i + 500]
        r = request(f"db:{table}", "POST", f"{SB_URL}/rest/v1/{table}?on_conflict={on_conflict}", json=chunk, timeout=60,
                    headers={"apikey": SB_KEY, "Authorization": f"Bearer {SB_KEY}", "Prefer": "resolution=merge-duplicates,return=minimal"})
        if r is None or r.status_code >= 400:
            print(f"db: {table} upsert failed after {n} rows: {'no response' if r is None else f'http_{r.status_code} {r.text[:200]}'}", file=sys.stderr)
            return n
        n += len(chunk)
    return n


DB_HIDE = {"company_source", "linkedin_url_source", "funding_source", "tech_source", "treg_usd", "source", "mobile_source"}  # provider names stay in the CSVs and raw_responses, never on the demo tables


MOBILE_COLS = ["mobile", "mobile_cc", "mobile_status", "mobile_source", "do_not_contact", "mobile_miss_reason"]


def db_write(accounts, people, run_id, mobile=True):
    """companies first (people/raw carry its FK), then people, then raw responses deduped by cache key. Blank strings become NULL.
    Without --mobile the mobile columns are left out of the upsert entirely, so a plain rerun never nulls numbers or opt-out flags bought earlier.
    People are deduped by id (one person under two input domains would otherwise hit the same key twice in one statement)."""
    clean = lambda row: {k: (None if v == "" else v) for k, v in row.items() if k not in DB_HIDE}
    people = list({p["id"]: p for p in people}.values())
    nc = db_upsert("companies", [clean({k: a.get(k) for k in ACCOUNT_COLS + ["last_enriched_at"]} | {"run_id": run_id}) for a in accounts], "domain")
    np_ = 0
    for with_mobile in (True, False):  # two uniform groups: rows with a conclusive mobile answer carry the mobile columns, the rest leave them untouched
        group = [p for p in people if bool(mobile and p.get("mobile_checked", True)) == with_mobile]
        pcols = [c for c in PEOPLE_COLS if with_mobile or c not in MOBILE_COLS] + ["id", "last_enriched_at"]
        if group:
            np_ += db_upsert("people", [clean({k: p.get(k) for k in pcols} | {"run_id": run_id}) for p in group], "id")
    nr = db_upsert("raw_responses", [r | {"run_id": run_id} for r in {r["cache_key"]: r for r in RAW}.values()], "cache_key")
    return f"companies {nc}, people {np_}, raw {nr}"


def request(label, method, url, **kw):
    """4 attempts on 429/5xx/transport errors; returns Response or None when exhausted."""
    for i in range(4):
        try:
            r = httpx.request(method, url, **kw)
            if r.status_code != 429 and r.status_code < 500:
                return r
            err = f"http_{r.status_code}"
        except httpx.TransportError as e:
            err = f"transport:{type(e).__name__}"
        log("retry", label, err)
        time.sleep(2 ** i)
    return None


def body_json(r):
    """Response body as JSON, or None when the provider sent something else (callers return an error, which is never cached)."""
    try:
        return r.json()
    except ValueError:
        log("bad_json", r.status_code, r.text[:200])
        return None


def treg_rest(endpoint, params, method, max_cost):
    """-> (body, http_status, cost_usd). The charge is the x-treg-cost-micro header, else _treg.charged_micro in the body."""
    kw = {"params": params} if method == "GET" else {"json": params}
    r = request(endpoint, method, TREG_URL + endpoint, timeout=180, headers={"X-Treg-Token": TREG_KEY, "X-Treg-Route-Max-Cost": str(max_cost)}, **kw)
    if r is None:
        return None, 0, 0.0
    body = body_json(r)
    micro = r.headers.get("x-treg-cost-micro") or get(body if isinstance(body, dict) else {}, "_treg.charged_micro") or 0
    return body, r.status_code, int(micro) / 1e6


def treg_cli(endpoint, params, method, max_cost):
    """-> (body, http_status, cost_usd) via the logged-in `treg` CLI; its --json envelope carries result and _treg.{charged_micro,http_status}."""
    args = ["treg", "--json", "call", endpoint, "--method", method, "-H", f"X-Treg-Route-Max-Cost: {max_cost}"]
    args += [x for k, v in params.items() for x in ("-p", f"{k}={v}")] if method == "GET" else ["--data", json.dumps(params)]
    p = subprocess.run(args, capture_output=True, text=True, timeout=200)
    try:
        out = json.loads(p.stdout)
    except ValueError:
        return {"error": (p.stderr or p.stdout).strip()[-300:]}, 0, 0.0
    t = out.get("_treg") or {}
    return out.get("result"), t.get("http_status") or (200 if p.returncode == 0 else 0), (t.get("charged_micro") or 0) / 1e6


def treg(endpoint, params, method="POST"):
    """One catalog call through the ledger. Returns {"output", "raw", "_treg"} (a routed treg.* id fills output; a direct provider id
    puts its JSON in raw) or {"error"}. The cache key is the bare endpoint id, so a --free-only run and a paid run replay each other.
    treg_402 = refused by the cost ceiling before any provider was asked (nothing charged); treg_422 = the router had no candidate or rejected an input."""
    def fn(key):
        cap = FREE_COST if FREE_ONLY else TREG_COST[endpoint]
        spent = sum(x for bk, x, c, _ in SPENT if bk == "treg" and not c)
        if MAX_SPEND is not None and spent + cap > MAX_SPEND:
            return {"error": "spend_cap"}
        wire = endpoint + (":free" if FREE_ONLY and endpoint in FREE_IDS else "")
        body, status, cost = (treg_rest if TREG_KEY else treg_cli)(wire, params, method, cap)
        log(endpoint, status, cost, json.dumps(body)[:700] if body is not None else None)
        if isinstance(body, dict) and "error" in body and status == 0:
            return body
        if status != 200:
            return {"error": f"treg_{status or 'no_response'}", "detail": str(body)[:200], "_cost": cost}
        if not isinstance(body, dict):
            return {"error": "bad_json", "_cost": cost}
        return {"output": body.get("output"), "raw": body.get("raw", body), "_treg": body.get("_treg"), "_cost": cost}
    return cached("treg", endpoint, params, fn)


# ---- field mapping: treg output -> schema columns ----

_UNIT = {"k": 1e3, "m": 1e6, "b": 1e9}


def money_range(v):
    """Revenue as the providers spell it ("$1B+", "10M-50M", 25000000, {"min","max"}) -> (low_usd, high_usd); either may be None."""
    if isinstance(v, (int, float)):
        return v, v
    if isinstance(v, dict):
        return get(v, "min", "low", "lower_bound_usd"), get(v, "max", "high", "upper_bound_usd")
    if isinstance(v, str):
        nums = [float(n) * _UNIT.get(u.lower(), 1) for n, u in re.findall(r"([\d][\d,]*\.?\d*)\s*([KMBkmb]?)", v.replace(",", ""))]
        return (nums[0], nums[1]) if len(nums) > 1 else (nums[0], None) if nums else (None, None)
    return None, None


def headcount(v):
    """employees as an int or a range string -> (employee_count, employee_count_range)."""
    if isinstance(v, (int, float)):
        return int(v), None
    if isinstance(v, str) and v.strip():
        return (int(v), None) if v.strip().isdigit() else (None, v.strip())
    return None, None


def joined(v, sep=";"):
    return sep.join(x if isinstance(x, str) else get(x, "name") or "" for x in v) or None if isinstance(v, list) else (v or None)


def map_company(out):
    """treg.companies.enrich output -> account columns (only what the provider filled)."""
    cnt, rng = headcount(out.get("employees"))
    low, high = money_range(out.get("revenue"))
    growth = out.get("headcount_growth")  # fraction over 12 months: 0.05 is 5% more people
    founded = out.get("founded")
    loc = out.get("location")
    return {k: v for k, v in {
        "company_name": out.get("name"), "website": out.get("website"), "description": out.get("description"), "tagline": out.get("tagline"),
        "industry": joined(out.get("industry"), "; "), "categories": joined(out.get("industry_category")), "company_type": out.get("company_type"),
        "specialities": joined(out.get("keywords")), "employee_count": cnt, "employee_count_range": rng,
        "headcount_growth_12m_pct": round(growth * 100, 1) if isinstance(growth, (int, float)) else None,
        "hq": ", ".join(str(x) for x in loc.values() if x) if isinstance(loc, dict) else loc, "country": out.get("country"),
        "founded_year": int(founded) if isinstance(founded, (int, float)) or (isinstance(founded, str) and founded.isdigit()) else None,
        "revenue_estimate_low_usd": low, "revenue_estimate_high_usd": high, "linkedin_url": out.get("linkedin_url"),
        "linkedin_followers": out.get("followers"), "funding_total_usd": out.get("funding_total"),
    }.items() if v is not None}


def split_name(p):
    """A people.search row carries a full name; the email finder wants first + last."""
    first, last = get(p, "first_name", "firstName"), get(p, "last_name", "lastName")
    if not (first and last):
        parts = (p.get("name") or "").split()
        first, last = (" ".join(parts[:-1]), parts[-1]) if len(parts) > 1 else (parts[0] if parts else None, None)
    return first, last


def person_params(r, dom):
    """linkedin_url plus domain + name: every input the router accepts, so more providers can answer. Blanks are left out (treg refuses placeholders)."""
    return {k: v for k, v in {"linkedin_url": r.get("linkedin_url"), "domain": dom, "first_name": r.get("first_name"), "last_name": r.get("last_name")}.items() if v}


def tech_names(resp, out):
    """Technology names from the company record when it has them (free with the call), else from the tech-stack lookup. -> {name: last_detected_ms | None}"""
    names = out.get("technologies") if isinstance(out.get("technologies"), list) else None
    if names:
        return {(n if isinstance(n, str) else get(n, "name") or ""): None for n in names if n}, "treg.companies.enrich"
    if resp is None or resp.get("error"):
        return None, None
    found = {}
    for t in rows_of(resp.get("raw"), "data", "technologies"):
        n = t if isinstance(t, str) else get(t, "name", "slug")
        if n:
            ld = get(t, "last_detected", "last_seen", "LastDetected") if isinstance(t, dict) else None
            found[n] = int(ld) if isinstance(ld, (int, float)) else (int(time.mktime(time.strptime(ld[:10], "%Y-%m-%d")) * 1000) if isinstance(ld, str) and len(ld) >= 10 else None)
    return found, "tomba"


# ---- free local steps ----

def dns_query(domain, rtype):
    """MX -> [(pref, host)], TXT -> [str]. Raises dns.resolver errors; caller maps them to statuses."""
    import dns.resolver  # ponytail: lazy import keeps the module importable without the DNS dependency for the offline self-check
    r = dns.resolver.Resolver()
    r.lifetime = 4.0
    ans = r.resolve(domain, rtype)
    if rtype == "MX":
        return sorted((a.preference, str(a.exchange).rstrip(".").lower()) for a in ans)
    return [b"".join(a.strings).decode(errors="ignore").lower() for a in ans]


def suffix_match(host, table, key):
    best, best_len = None, 0
    for name, entry in table.items():
        for suf in entry[key]:
            if (host == suf or host.endswith("." + suf)) and len(suf) > best_len:
                best, best_len = name, len(suf)
    return best


def classify_mx(hosts, spf):
    """Gateway = first MX host (preference order) matching a gateway suffix; mailbox from MX when direct, else from SPF include."""
    seg = next((v for h in hosts if (v := suffix_match(h, GATEWAY_MAP["gateways"], "suffixes"))), None)
    mx_prov = None if seg else next((p for h in hosts if (p := suffix_match(h, GATEWAY_MAP["mailbox_providers"], "mx_suffixes"))), None)
    prov = mx_prov or next((p for p, e in GATEWAY_MAP["mailbox_providers"].items() if any(f"include:{i}" in spf for i in e["spf_includes"])), None)
    # "none" only when the MX itself is a known mailbox host; an unmapped MX with an SPF hint is still an unidentified hop
    return {"seg_vendor": seg or ("none" if mx_prov else "unknown"), "mailbox_provider": prov or "other", "mx_hosts": "|".join(hosts)}


def mail_gateway(d):
    """Free: what sits in front of the domain's inbox. nxdomain/no_mx/null_mx are definitive and cached; timeouts are errors and retried next run."""
    def fn(key):
        import dns.exception
        import dns.resolver
        try:
            hosts = [h for _, h in dns_query(d, "MX")]
        except dns.resolver.NXDOMAIN:
            return {"raw": {"status": "nxdomain"}, "_cost": 0.0}
        except dns.resolver.NoAnswer:
            return {"raw": {"status": "no_mx"}, "_cost": 0.0}
        except (dns.exception.Timeout, dns.resolver.NoNameservers, dns.resolver.LifetimeTimeout) as e:
            return {"error": f"dns_{type(e).__name__.lower()}"}
        if hosts in ([""], ["."]):
            return {"raw": {"status": "null_mx", "mx_hosts": ""}, "_cost": 0.0}
        try:
            spf = next((t for t in dns_query(d, "TXT") if t.startswith("v=spf1")), "")
        except Exception:  # SPF is a fallback signal only; any TXT failure just means "no SPF"
            spf = ""
        return {"raw": {"status": "ok", "spf": spf} | classify_mx(hosts, spf), "_cost": 0.0}
    return cached("dns", "mx_lookup", {"domain": d}, fn)


def linkedin_from_site(d):
    """Free and precise: the company's own homepage usually links its LinkedIn page."""
    def fn(key):
        try:
            r = httpx.get(f"https://{d}", follow_redirects=True, timeout=15, headers={"User-Agent": "Mozilla/5.0"})
        except httpx.HTTPError as e:
            return {"error": f"site_{type(e).__name__}"}
        if r.status_code >= 400 and r.status_code not in (404, 410):  # bot walls / outages are retried next run; a missing page is a real miss
            return {"error": f"site_http_{r.status_code}"}
        slugs = [m.group(1).rstrip("/").lower() for m in LI_COMPANY.finditer(r.text)] if r.status_code < 400 else []
        return {"slug": slugs[0] if slugs else None, "status": r.status_code}
    return cached("web", "homepage_linkedin", {"domain": d}, fn)


def enrich_domain(d, titles, max_people, mobile=False):
    global CUR_DOMAIN
    CUR_DOMAIN = d
    start = len(SPENT)
    a = {"domain": d}

    mx = mail_gateway(d)  # 1. free DNS, before any paid step: gateway vendor + mailbox provider per company
    if mx.get("error") or (mx.get("raw") or {}).get("status") != "ok":
        a["seg_miss_reason"] = mx.get("error") or (mx.get("raw") or {}).get("status") or "no_mx"
    else:
        a.update({k: mx["raw"][k] for k in ("seg_vendor", "mailbox_provider", "mx_hosts")})

    # 2. company record: one routed call fills identity, size, growth, revenue, funding total (and technologies when the provider has them)
    resp = treg("treg.companies.enrich", {"domain": d})
    out = resp.get("output") or {}
    pd = norm_domain(out.get("domain") or out.get("website")) if out.get("name") else None
    if resp.get("error") or not out.get("name") or (pd and pd != d):  # a record for another domain is quarantined: nothing of it reaches this account
        a["company_miss_reason"] = a["funding_miss_reason"] = resp.get("error") or (f"domain_mismatch:{pd}" if out.get("name") else "no_company_match")
        out = {}
    else:
        a.update(map_company(out))
        a["company_source"] = "treg:" + str(get(resp, "_treg.served_by") or "routed")
        a["linkedin_url_source"] = "treg" if a.get("linkedin_url") else None

    # 3. funding: the company record (free with it) > funding rounds by website (paid, rounds only). A 0 from the record is a real zero.
    if a.get("funding_total_usd") is not None:
        a["funding_source"] = "treg"
    else:
        resp = treg("aviato.companies.funding_rounds", {"website": d, "perPage": 20, "page": 0}, method="GET")  # ponytail: first 20 rounds only; paginate if a company ever has more
        all_rounds = rows_of(resp.get("raw"), "fundingRounds")
        rounds = [r for r in all_rounds if r.get("announcedOn")]
        if all_rounds:
            known = all(isinstance(r.get("moneyRaised"), (int, float)) for r in all_rounds)  # an undisclosed round (dated or not) makes the total unknown, not smaller
            a.update({"funding_source": "aviato", "funding_total_usd": sum(r["moneyRaised"] for r in all_rounds) if known else None})
            if rounds:  # the latest round needs a date; the total does not
                last = max(rounds, key=lambda r: r["announcedOn"])
                a.update({"last_round_type": last.get("stage"), "last_round_amount_usd": last.get("moneyRaised"), "last_round_date": last["announcedOn"][:10]})
            a.pop("funding_miss_reason", None)
            total = get(resp, "raw.totalResults")  # live pages carry totalResults and pages next to fundingRounds (measured 2026-12-22)
            if not known:
                a["funding_miss_reason"] = "undisclosed_amounts"
            elif total > len(all_rounds) if isinstance(total, int) else len(all_rounds) >= 20:
                a["funding_miss_reason"] = f"possibly_partial:{len(all_rounds)}_rounds"  # more rounds exist than this page holds; the total stands but is low
        else:
            a["funding_miss_reason"] = a.get("funding_miss_reason") or resp.get("error") or "not_available"

    # 4. LinkedIn URL, free: homepage footer link (the company's own claim) > the company record
    site = linkedin_from_site(d)
    if site.get("slug"):
        a["linkedin_url"], a["linkedin_url_source"] = f"https://www.linkedin.com/company/{site['slug']}", "homepage"
    if not a.get("linkedin_url"):
        a["linkedin_miss_reason"] = site.get("error") or "no_linkedin_url"

    # 5. tech stack: names from the company record when present, else one tech-stack lookup; stale split applies when a date comes with a name
    tresp = None if out.get("technologies") else treg("tomba.companies.tech_stack", {"domain": d}, method="GET")
    t, src = tech_names(tresp, out)
    if t:
        cut = (time.time() - STALE_TECH_DAYS * 86400) * 1000
        a["tech_stack"] = ";".join(n for n, ld in t.items() if not ld or ld >= cut) or None
        a["tech_stale"] = ";".join(n for n, ld in t.items() if ld and ld < cut) or None
        seen = [ld for ld in t.values() if ld]
        a["tech_last_detected"] = time.strftime("%Y-%m-%d", time.gmtime(max(seen) / 1000)) if seen else None
        a["tech_source"] = src
    else:
        a["tech_miss_reason"] = (tresp or {}).get("error") or "no_tech_result"

    # 6. job postings: one routed call scoped to the domain, last 30 days
    resp = treg("treg.companies.jobs", {"domain": d, "posted_within_days": 30, "limit": JOBS_MAX})
    jobs = rows_of(resp.get("output") or {}, "jobs") if not resp.get("error") else []
    if resp.get("error"):
        a["jobs_miss_reason"] = resp["error"]
    elif not jobs:
        a["jobs_miss_reason"] = "no_jobs"
    else:
        total = get(resp, "output.count")
        a["jobs_total"] = total if isinstance(total, int) else len(jobs)  # integer always (schema column); a capped fetch without the total is a lower bound
        a["jobs_newest_posted"] = max(((get(j, "posted_at", "date_posted", "posted_date", "postedDate", "first_seen", "created_at") or "")[:10] for j in jobs), default=None) or None
        a["job_titles"] = ";".join(dict.fromkeys(get(j, "title", "job_title", "name") for j in jobs if get(j, "title", "job_title", "name"))) or None

    # 7. titles at company: everyone treg's providers list under the domain, your targets first
    resp = treg("treg.people.search", {"company_domain": d, "limit": 50})
    staff = rows_of(resp.get("output") or {}, "people") if not resp.get("error") else []
    names = sorted({p.get("title") for p in staff if p.get("title")}, key=lambda n: (not match_titles(n, titles), n))
    a["titles_at_company"] = ";".join(names[:50]) or None
    if not names:
        a["titles_miss_reason"] = resp.get("error") or "no_titles"

    # 8. people: title-scoped search; alias domains (rebrand, legacy site) only when nobody is indexed under the input domain
    # ponytail: link shorteners would pull people from the shortener's own company; extend the tuple when a new one shows up
    aliases = sorted(x for x in {norm_domain(a.get("website"))} if x and x != d and x not in ("bit.ly", "lnkd.in", "linktr.ee", "t.co"))
    url_of = lambda p: u if (u := get(p, "profile_url", "linkedin_url")) and u.startswith("http") else None  # providers write N/A for a missing profile; treg refuses placeholders
    person_key = lambda p: (url_of(p) or "").lower().rstrip("/") or f"{p.get('name')}".lower()  # URL variants collapse, no-URL people stay distinct
    uniq, scanned, pstart, dom = {}, 0, len(SPENT), d
    for p in staff:  # matches already seen in the titles call count, free
        if match_titles(p.get("title"), titles):
            uniq.setdefault(person_key(p), p)
    for dom in [d] + aliases:
        resp = treg("treg.people.search", {"company_domain": dom, "title": titles, "limit": 50})
        found = rows_of(resp.get("output") or {}, "people") if not resp.get("error") else []
        scanned += len(found)
        for p in found:  # providers filter titles best effort; the local match is the one that counts
            if match_titles(p.get("title"), titles):
                uniq.setdefault(person_key(p), p)
        if scanned or resp.get("error") or uniq:
            break
    people = list(uniq.values())[:max_people]
    a["title_matches"] = len(people)
    if resp.get("error") and not people:
        a["people_miss_reason"] = resp["error"]
    elif not scanned and not people:
        a["people_miss_reason"] = "no_people"
    elif not people:
        a["people_miss_reason"] = "no_title_match"
    rows = []
    for p in people:
        first, last = split_name(p)
        url = url_of(p)
        rows.append({"domain": d, "company_name": a.get("company_name"), "first_name": first, "last_name": last, "title": p.get("title"), "linkedin_url": url,
                     "source": "treg" if dom == d else f"treg:{dom}", "id": (url or "").lower().rstrip("/") or f"{d}|{first}|{last}"})
    found_ts = [ts for _, _, _, ts in SPENT[pstart:] if ts]
    for r in rows:  # 9. email finder: the Pro route checks the address; billed on a hit only. Mail routing per address comes from DNS, free
        n = len(SPENT)
        resp = treg("treg.people.email.find", person_params(r, dom))
        em = resp.get("output") or {}
        if em.get("email"):
            verdict = get(resp, "_treg.verification.verdict", "_treg.verification.status")
            status = "valid" if em.get("verified") is True and not verdict else (verdict or ("invalid" if em.get("verified") is False else "unverified"))
            edom = em["email"].rsplit("@", 1)[-1].lower()
            route = (mx.get("raw") or {}) if edom == d else (mail_gateway(edom).get("raw") or {})
            r.update(email=em["email"], email_status=status, email_catch_all=bool(get(resp, "_treg.verification.catch_all")) or "catch" in status,
                     email_domain=edom, mx_provider=route.get("mailbox_provider"), mx_gateway_type=route.get("seg_vendor"),
                     mx_security_gateway=route.get("seg_vendor") not in (None, "none", "unknown") if route.get("seg_vendor") else None,
                     email_verified_at=time.strftime("%Y-%m-%d", time.gmtime(max((ts for _, _, _, ts in SPENT[n:] if ts), default=time.time()))))
            if status not in ("valid", "valid_catch_all", "catch_all", "accept_all"):  # kept for the record, flagged as not outreach-ready
                r["email_miss_reason"] = f"status_{status}"
        else:
            r["email_miss_reason"] = resp.get("error") or "no_email"
        if mobile:  # 10. --mobile: the Pro route returns only a number that matches the person's name; billed on a hit
            resp = treg("treg.people.phone.find", person_params(r, dom))
            ph = resp.get("output") or {}
            r["mobile_checked"] = not resp.get("error")  # a refused or failed call is inconclusive: stored mobile columns stay untouched
            if ph.get("phone"):
                r.update(mobile=ph["phone"], mobile_cc=ph.get("country_code"), mobile_status=ph.get("line_type") or get(resp, "_treg.verification.verdict"),
                         mobile_source=get(resp, "_treg.served_by"))
            else:
                r["mobile_miss_reason"] = resp.get("error") or "no_mobile"
        own_ts = [ts for _, _, _, ts in SPENT[n:] if ts]
        r["last_enriched_at"] = iso(max(found_ts + own_ts)) if found_ts + own_ts else None  # newest fetch behind this person: their people-search page, email or mobile lookup

    a["treg_usd"] = round(sum(x for bk, x, _, _ in SPENT[start:] if bk == "treg"), 6)
    fetched = [ts for _, _, _, ts in SPENT[start:] if ts]
    a["data_as_of"] = time.strftime("%Y-%m-%d", time.gmtime(min(fetched))) if fetched else None  # oldest response behind this row
    a["last_enriched_at"] = iso(max(fetched)) if fetched else None  # newest live fetch behind this row; cache-served reruns leave it unchanged
    CUR_DOMAIN = None
    return a, rows


def write_csvs(accounts, people, out_dir):
    for name, cols, data in (("accounts.csv", ACCOUNT_COLS, accounts), ("people.csv", PEOPLE_COLS, people)):
        with open(Path(out_dir) / name, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols, restval="", extrasaction="ignore")
            w.writeheader()
            w.writerows(data)


def main():
    global DRY, MAX_AGE_DAYS, MAX_SPEND, FREE_ONLY
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--input", required=True, help="CSV with a 'domain' column")
    ap.add_argument("--titles", required=True, help='comma-separated title substrings, e.g. "VP Sales,Head of RevOps"')
    ap.add_argument("--limit", type=int, help="only the first N domains")
    ap.add_argument("--max-people", type=int, default=5)
    ap.add_argument("--mobile", action="store_true", help="also look up a mobile number per contact (paid on a hit, off by default)")
    ap.add_argument("--dry-run", action="store_true", help="plan calls, touch no network")
    ap.add_argument("--max-age", type=int, metavar="DAYS", help="re-fetch cached responses older than DAYS (re-bills only those); default: cache never expires")
    ap.add_argument("--max-spend", type=float, metavar="USD", help="stop making live treg calls once this run has spent USD; the rest carry a spend_cap miss reason")
    ap.add_argument("--free-only", action="store_true", help="stay inside treg's daily free allowance: ':free' ids and a $0.001 ceiling on every call; paid-only steps report treg_402")
    ap.add_argument("--out-dir", default=".")
    ap.add_argument("--no-db", action="store_true", help="skip the Supabase upsert even when keys are set")
    args = ap.parse_args()
    DRY, MAX_AGE_DAYS, MAX_SPEND, FREE_ONLY = args.dry_run, args.max_age, args.max_spend, args.free_only
    titles = [t.strip() for t in args.titles.split(",") if t.strip()]
    with open(args.input, newline="") as f:
        reader = csv.DictReader(f)
        if "domain" not in (reader.fieldnames or []):
            sys.exit(f"{args.input}: no 'domain' column (found: {', '.join(reader.fieldnames or [])})")
        domains = [norm_domain(r.get("domain")) for r in reader]
    domains = list(dict.fromkeys(d for d in domains if d))[: args.limit]
    if not domains or not titles or args.max_people < 1 or (args.limit or 1) < 1 or (args.max_age or 0) < 0 or (args.max_spend or 0) < 0:  # fail before any network call or output file is touched
        sys.exit("nothing to do: need at least one domain, one title, --max-people >= 1, --limit >= 1, --max-age >= 0, --max-spend >= 0")
    Path(args.out_dir).mkdir(parents=True, exist_ok=True)
    load_cache()

    accounts, people = [], []
    for d in domains:
        try:
            a, ps = enrich_domain(d, titles, args.max_people, args.mobile)
        except Exception as e:  # one bad provider payload must not lose the domains already enriched
            print(f"{d}: failed with {type(e).__name__}: {str(e)[:200]}", file=sys.stderr)
            a, ps = {"domain": d, "company_miss_reason": f"exception:{type(e).__name__}", "title_matches": 0}, []
        accounts.append(a)
        people += ps
        print(f"{d}: {a.get('company_name') or '-'} | jobs={a.get('jobs_total')} | people={a['title_matches']} | treg ${a.get('treg_usd', 0):.4f}", file=sys.stderr)

    if DRY:
        print(f"DRY RUN: {len(domains)} domains, {len(PLANNED)} network calls planned (cached ones excluded):", file=sys.stderr)
        for p in sorted(set(PLANNED)):
            print(f"  {p} x{PLANNED.count(p)}", file=sys.stderr)
        caps = " + ".join(f"${v} {k.split('.', 1)[1]}" for k, v in TREG_COST.items() if args.mobile or k != "treg.people.phone.find")
        print(f"Ceiling per domain (X-Treg-Route-Max-Cost, usual charge is far lower): {caps}; email and mobile once per contact (<= --max-people)", file=sys.stderr)
        return
    write_csvs(accounts, people, args.out_dir)
    spent = sum(x for bk, x, c, _ in SPENT if bk == "treg" and not c)
    live = sum(1 for bk, _, c, _ in SPENT if bk == "treg" and not c)
    db = "off" if args.no_db or not (SB_URL and SB_KEY) else db_write(accounts, people, RUN_ID, args.mobile)
    print(f"Wrote accounts.csv ({len(accounts)}) and people.csv ({len(people)}). "
          f"Run cost: treg ${spent:.4f} over {live} live calls | {sum(1 for _, _, c, _ in SPENT if c)} cached calls | db: {db}", file=sys.stderr)


if __name__ == "__main__":
    main()
