"""Offline self-check: uv run pytest -q (or uv run python test_enrich.py, prints "ok"). No network: every treg call is a fake shaped like a real response."""
import copy
import json
import sys
import tempfile
import time
from pathlib import Path

import enrich as e

e.SB_URL, e.SB_KEY = "", None  # never touch a real database from the self-check
e.CACHE_PATH = Path(tempfile.mkdtemp()) / "calls.jsonl"


class R:
    def __init__(s, code, body, text="", headers=None): s.status_code, s._b, s.text, s.headers = code, body, text, headers or {}
    def json(s):
        if s._b is None: raise ValueError("bad json")
        return s._b


# ---- fakes shaped like real treg answers (probed 2026-12-22: getleadsio, leadocean, blitzapi routes; paid run 2026-12-22: hirebase jobs, aviato rounds, tomba tech) ----
def routed(output, served_by, extra_treg=None, raw=None):
    return {"output": output, "raw": raw or {"ok": True}, "_treg": {"served_by": served_by, "outcome": "hit", "charged_micro": 0} | (extra_treg or {})}

COMPANY = routed({"name": "Acme", "domain": "acme.com", "website": "acme.com", "description": "Payments.", "industry": "Financial Services", "industry_category": ["B2B", "SaaS"],
                  "employees": "51-200", "headcount_growth": 0.124, "location": "Austin, Texas, US", "country": "US", "founded": "2015", "linkedin_url": "https://www.linkedin.com/company/acme",
                  "revenue": "$20M-$50M", "company_type": "Privately Held", "funding_total": 5000000, "technologies": ["React", {"name": "HubSpot"}]}, "getleadsio.companies.enrich")
PERSON = lambda name, url, title: {"name": name, "profile_url": url, "title": title, "company": "Acme", "company_domain": "acme.com", "location": "Austin, TX, US", "summary": title}
STAFF = routed({"people": [PERSON("Ann Lee", "https://www.linkedin.com/in/annlee", "VP Sales"), PERSON("Bob Ray", "https://www.linkedin.com/in/bobray", "Engineer")], "count": None, "next_cursor": None}, "leadocean.people.search")
LEADS = routed({"people": [PERSON("Ann Lee", "https://www.linkedin.com/in/annlee", "VP Sales"), PERSON("Ann Lee", "https://www.linkedin.com/in/AnnLee/", "Vp Sales"),
                           PERSON("Bob Ray", "https://www.linkedin.com/in/bobray", "Engineer")], "count": None, "next_cursor": None}, "leadocean.people.search")
EMAIL = routed({"email": "ann@acme.com", "confidence": 0.9, "verified": True}, "blitzapi.people.email.find", {"verification": {"verdict": "valid", "catch_all": False}})
PHONE = routed({"phone": "+15550001234", "line_type": "mobile", "country_code": "US"}, "blitzapi.people.phone.find")
# live hirebase rows spell the title job_title and the date date_posted (plus job_title_raw, first_ingested, application_link, ...); older routes used title / posted_at
JOBS = routed({"jobs": [{"job_title": "AE", "job_title_raw": "AE", "date_posted": "2026-09-01", "first_ingested": "2026-09-01T06:08:51.339000", "job_board": "greenhouse"},
                        {"title": "SDR Manager", "posted_at": "2026-08-20"}], "count": 41, "next_cursor": None}, "hirebase.jobs.search")
AVIATO = {"raw": {"fundingRounds": [{"announcedOn": "2020-02-25T00:00:00.000Z", "moneyRaised": 306066, "stage": "Seed", "name": "Seed Round - Acme"},
                                    {"announcedOn": "2022-05-04T00:00:00.000Z", "moneyRaised": 14300000, "stage": "Series A", "name": "Series A - Acme"}], "pages": 1, "totalResults": 2}}
TOMBA = {"raw": {"domain": "acme.com", "data": [{"slug": "contentful", "name": "Contentful", "categories": [{"name": "CMS"}]}, {"slug": "java", "name": "Java"}]}}
MX_OK = {"raw": {"status": "ok", "seg_vendor": "mimecast", "mailbox_provider": "google", "mx_hosts": "us-smtp-inbound-1.mimecast.com"}}

FAKES = {"treg.companies.enrich": COMPANY, "aviato.companies.funding_rounds": AVIATO, "tomba.companies.tech_stack": TOMBA, "treg.companies.jobs": JOBS,
         "treg.people.email.find": EMAIL, "treg.people.phone.find": PHONE}


def fake_treg(endpoint, params, method="POST"):
    if endpoint == "treg.people.search":
        return LEADS if params.get("title") else STAFF
    return copy.deepcopy(FAKES[endpoint])


def use_fakes(treg=fake_treg, mx=lambda d: MX_OK, site=lambda d: {"slug": "acme-inc"} if d == "acme.com" else {"slug": None}):
    e.treg, e.mail_gateway, e.linkedin_from_site = treg, mx, site


real_treg, real_mx, real_site, real_req, real_run = e.treg, e.mail_gateway, e.linkedin_from_site, e.request, e.subprocess.run


def test_helpers():
    assert e.norm_domain("https://www.Stripe.com/about?x=1") == "stripe.com"
    assert e.norm_domain(None) == "" and e.norm_domain(" acme.io/ ") == "acme.io"
    assert e.match_titles("Senior VP of Sales, EMEA", ["vp sales", "VP of Sales"])
    assert not e.match_titles(None, ["CEO"]) and not e.match_titles("Engineer", ["Sales"])
    assert e.rows_of({"companies": [{"a": 1}]}) == [{"a": 1}] and e.rows_of([1]) == [1] and e.rows_of({"x": 1}) == []
    assert e.rows_of({"result": {"data": {"rows": [1, 2]}}}) == [1, 2]
    assert e.get({"a": {"b": 0}}, "a.b") == 0 and e.get({"a": {}}, "a.b", "c") is None


def test_mail_gateway_classification():
    assert e.classify_mx(["mx0a-00123.pphosted.com", "mx0b-00123.pphosted.com"], "v=spf1 include:spf.protection.outlook.com -all") == {"seg_vendor": "proofpoint", "mailbox_provider": "microsoft", "mx_hosts": "mx0a-00123.pphosted.com|mx0b-00123.pphosted.com"}
    assert e.classify_mx(["aspmx.l.google.com"], "") == {"seg_vendor": "none", "mailbox_provider": "google", "mx_hosts": "aspmx.l.google.com"}
    assert e.classify_mx(["mail.selfhosted.io"], "")["seg_vendor"] == "unknown" and e.classify_mx(["mail.selfhosted.io"], "")["mailbox_provider"] == "other"
    # an unmapped MX with a Google SPF hint stays an unidentified hop, not a confirmed "none"
    assert e.classify_mx(["mx.unknown-gateway.test"], "v=spf1 include:_spf.google.com ~all") == {"seg_vendor": "unknown", "mailbox_provider": "google", "mx_hosts": "mx.unknown-gateway.test"}


def test_ledger_replays_and_never_caches_errors():
    calls = []
    fn = lambda key: (calls.append(key), {"raw": {"rows": [1]}, "_cost": 0.02})[1]
    assert e.cached("treg", "t", {"x": 1}, fn)["raw"] == {"rows": [1]}
    assert e.cached("treg", "t", {"x": 1}, fn)["raw"] == {"rows": [1]} and len(calls) == 1
    assert [x[:3] for x in e.SPENT[-2:]] == [("treg", 0.02, False), ("treg", 0.02, True)] and e.SPENT[-1][3] > 0
    assert [r["from_cache"] for r in e.RAW[-2:]] == [False, True] and e.RAW[-1]["cache_key"] == e.RAW[-2]["cache_key"] and e.RAW[-1]["tool"] == "t" and e.RAW[-1]["fetched_at"].endswith("Z")
    # --max-age: a record older than the limit is re-fetched, then served again
    rec = next(r for r in e.CACHE.values() if r["id"] == "t" and r["resp"]["raw"] == {"rows": [1]}); rec["ts"] = time.time() - 2 * 86400
    e.MAX_AGE_DAYS = 1
    e.cached("treg", "t", {"x": 1}, fn); assert len(calls) == 2
    e.cached("treg", "t", {"x": 1}, fn); assert len(calls) == 2
    e.MAX_AGE_DAYS = None
    e.cached("treg", "t", {"x": 2}, lambda k: {"error": "treg_402"})
    e.cached("treg", "t", {"x": 2}, lambda k: (calls.append("again"), {"error": "treg_402"})[1])
    assert calls[-1] == "again" and e.SPENT[-1][3] == 0  # a failed attempt records no fetch time
    assert not any(r["payload"] == {"x": 2} for r in e.RAW)  # errors are neither cached nor mirrored to the DB
    # a truncated cache tail is skipped, not fatal
    e.CACHE_PATH.write_text('{"key": "k9", "backend": "b", "id": "t", "resp": {}, "cost": 0, "ts": 1}\n{"key": "k10", "trunc')
    e.CACHE.clear(); e.load_cache(); assert set(e.CACHE) == {"k9"}
    assert e.body_json(R(200, None)) is None


def test_treg_client_rest_and_cli():
    """REST when TREG_API_KEY is set (charge from the x-treg-cost-micro header), else the CLI envelope; the max-cost header rides on every call;
    402 and transport failures are errors (not cached); --free-only rewrites routed ids only and caps at $0.001; the cache key ignores the suffix."""
    seen = []
    e.TREG_KEY = "k"
    e.request = lambda label, method, url, **kw: (seen.append((method, url, kw["headers"], kw.get("json") or kw.get("params"))),
                                                 R(200, {"output": {"name": "Acme"}, "raw": {}, "_treg": {"charged_micro": 1}}, headers={"x-treg-cost-micro": "1010"}))[1]
    resp = real_treg("treg.companies.enrich", {"domain": "a.test"})
    assert resp["output"] == {"name": "Acme"} and e.SPENT[-1][:3] == ("treg", 0.00101, False)
    m, url, h, body = seen[-1]
    assert (m, url, body) == ("POST", "https://treg.to/call/treg.companies.enrich", {"domain": "a.test"}) and h["X-Treg-Route-Max-Cost"] == "0.05" and h["X-Treg-Token"] == "k"
    real_treg("aviato.companies.funding_rounds", {"website": "a.test", "perPage": 20, "page": 0}, method="GET")
    assert seen[-1][0] == "GET" and seen[-1][3] == {"website": "a.test", "perPage": 20, "page": 0} and seen[-1][2]["X-Treg-Route-Max-Cost"] == "0.02"
    e.request = lambda *a, **k: R(402, {"error": "max cost exceeded"}, headers={})
    assert real_treg("treg.companies.enrich", {"domain": "b.test"})["error"] == "treg_402" and e.SPENT[-1][3] == 0
    e.request = lambda *a, **k: None
    assert real_treg("treg.companies.enrich", {"domain": "c.test"})["error"] == "treg_no_response"
    # --free-only: ':free' only on routed ids, $0.001 ceiling everywhere, same cache key as the paid run
    e.FREE_ONLY = True
    e.request = lambda label, method, url, **kw: (seen.append((method, url, kw["headers"], None)), R(200, {"output": {"name": "B"}, "raw": {}}, headers={}))[1]
    assert real_treg("treg.companies.enrich", {"domain": "b.test"})["output"] == {"name": "B"} and seen[-1][1].endswith("treg.companies.enrich:free") and seen[-1][2]["X-Treg-Route-Max-Cost"] == "0.001"
    real_treg("tomba.companies.tech_stack", {"domain": "b.test"}, method="GET"); assert seen[-1][1].endswith("/tomba.companies.tech_stack") and e.SPENT[-1][1] == 0
    real_treg("treg.companies.jobs", {"domain": "b.test"}); assert seen[-1][1].endswith("/treg.companies.jobs")  # no daily allowance: bare id, the $0.001 ceiling refuses it
    e.FREE_ONLY = False
    assert real_treg("treg.companies.enrich", {"domain": "b.test"})["output"] == {"name": "B"} and e.SPENT[-1][2] is True  # replayed from the free run's record
    # --max-spend: once the run has spent it, the next live call is refused locally with no network
    e.MAX_SPEND, hits = 0.001, []
    e.request = lambda *a, **k: (hits.append(1), R(200, {"output": {}}, headers={}))[1]
    assert real_treg("treg.companies.enrich", {"domain": "d.test"})["error"] == "spend_cap" and not hits
    e.MAX_SPEND = None
    # CLI path: --json envelope with result + _treg
    e.TREG_KEY = None
    class P:
        def __init__(s, out, err="", rc=0): s.stdout, s.stderr, s.returncode = out, err, rc
    argv = []
    e.subprocess.run = lambda args, **kw: (argv.append(args), P(json.dumps({"result": {"output": {"email": "x@y.test"}, "raw": {}, "_treg": {}}, "_treg": {"charged_micro": 990, "http_status": 200}})))[1]
    resp = real_treg("treg.people.email.find", {"domain": "y.test", "first_name": "X", "last_name": "Y"})
    assert resp["output"]["email"] == "x@y.test" and e.SPENT[-1][1] == 0.00099
    assert argv[-1][:4] == ["treg", "--json", "call", "treg.people.email.find"] and "X-Treg-Route-Max-Cost: 0.05" in argv[-1] and json.loads(argv[-1][-1]) == {"domain": "y.test", "first_name": "X", "last_name": "Y"}
    e.subprocess.run = lambda args, **kw: (argv.append(args), P(json.dumps({"result": {"fundingRounds": []}, "_treg": {"charged_micro": 0, "http_status": 200}})))[1]
    assert real_treg("aviato.companies.funding_rounds", {"website": "y.test", "perPage": 20, "page": 0}, method="GET")["raw"] == {"fundingRounds": []} and argv[-1][-2:] == ["-p", "page=0"]
    e.subprocess.run = lambda args, **kw: P("", "not logged in", 1)
    assert real_treg("treg.companies.enrich", {"domain": "z.test"})["error"] == "not logged in"
    e.subprocess.run = lambda args, **kw: P(json.dumps({"result": {"error": "max cost"}, "_treg": {"http_status": 402}}))
    assert real_treg("treg.companies.enrich", {"domain": "z2.test"})["error"] == "treg_402"
    e.request, e.subprocess.run = real_req, real_run


def test_company_mapping():
    a = e.map_company(COMPANY["output"])
    assert a["company_name"] == "Acme" and a["employee_count_range"] == "51-200" and "employee_count" not in a and a["headcount_growth_12m_pct"] == 12.4
    assert a["revenue_estimate_low_usd"] == 20e6 and a["revenue_estimate_high_usd"] == 50e6 and a["founded_year"] == 2015 and a["categories"] == "B2B;SaaS"
    assert a["hq"] == "Austin, Texas, US" and a["country"] == "US" and a["funding_total_usd"] == 5000000 and a["linkedin_url"] == "https://www.linkedin.com/company/acme"
    b = e.map_company({"name": "Stripe", "employees": "10001+", "revenue": "$1B+", "founded": 2010, "location": {"city": "SF", "country": "US"}, "headcount_growth": None})
    assert b["employee_count_range"] == "10001+" and b["revenue_estimate_low_usd"] == 1e9 and "revenue_estimate_high_usd" not in b and b["founded_year"] == 2010 and b["hq"] == "SF, US"
    c = e.map_company({"name": "X", "employees": 240, "revenue": 3e7})
    assert c["employee_count"] == 240 and "employee_count_range" not in c and c["revenue_estimate_low_usd"] == c["revenue_estimate_high_usd"] == 3e7
    assert e.money_range("unknown") == (None, None) and e.headcount(None) == (None, None)
    assert e.split_name({"name": "Mary Jane Watson"}) == ("Mary Jane", "Watson") and e.split_name({"name": "Cher"}) == ("Cher", None) and e.split_name({"first_name": "A", "last_name": "B"}) == ("A", "B")
    assert e.person_params({"linkedin_url": None, "first_name": "A", "last_name": "B"}, "x.test") == {"domain": "x.test", "first_name": "A", "last_name": "B"}


def test_enrich_domain_full_card():
    use_fakes()
    a, ps = e.enrich_domain("acme.com", ["vp sales"], 5)
    assert a["linkedin_url"] == "https://www.linkedin.com/company/acme-inc" and a["linkedin_url_source"] == "homepage"
    assert a["company_name"] == "Acme" and a["company_source"] == "treg:getleadsio.companies.enrich" and a["employee_count_range"] == "51-200" and a["hq"] == "Austin, Texas, US"
    assert a["funding_total_usd"] == 5e6 and a["funding_source"] == "treg" and "last_round_type" not in a
    assert a["jobs_total"] == 41 and a["job_titles"] == "AE;SDR Manager" and a["jobs_newest_posted"] == "2026-09-01"
    assert a["tech_stack"] == "React;HubSpot" and a["tech_source"] == "treg.companies.enrich" and a["tech_stale"] is None  # no last-detected date: nothing can be stale
    assert a["titles_at_company"] == "VP Sales;Engineer" and a["title_matches"] == 1
    assert a["seg_vendor"] == "mimecast" and a["mailbox_provider"] == "google" and "seg_miss_reason" not in a
    assert ps == [{"domain": "acme.com", "company_name": "Acme", "first_name": "Ann", "last_name": "Lee", "title": "VP Sales", "linkedin_url": "https://www.linkedin.com/in/annlee", "source": "treg",
                   "id": "https://www.linkedin.com/in/annlee", "last_enriched_at": None, "email": "ann@acme.com", "email_status": "valid", "email_catch_all": False, "email_domain": "acme.com",
                   "mx_provider": "google", "mx_gateway_type": "mimecast", "mx_security_gateway": True, "email_verified_at": time.strftime("%Y-%m-%d", time.gmtime())}]
    assert not any(k.endswith("miss_reason") for k in a)
    assert "mobile" not in ps[0] and "mobile_miss_reason" not in ps[0]  # mobile is opt-in
    _, psm = e.enrich_domain("acme.com", ["vp sales"], 5, mobile=True)
    assert psm[0]["mobile"] == "+15550001234" and psm[0]["mobile_cc"] == "US" and psm[0]["mobile_status"] == "mobile" and psm[0]["mobile_source"] == "blitzapi.people.phone.find" and psm[0]["mobile_checked"] is True
    # quarantine: a record for another domain contributes nothing, funding falls back to the rounds lookup
    use_fakes(treg=lambda ep, params, method="POST": copy.deepcopy(COMPANY) if ep == "treg.companies.enrich" else fake_treg(ep, params, method))
    a3, _ = e.enrich_domain("other.com", ["vp sales"], 5)
    assert a3["company_miss_reason"] == "domain_mismatch:acme.com" and "revenue_estimate_high_usd" not in a3 and a3["funding_source"] == "aviato" and a3["funding_total_usd"] == 14606066
    assert a3["last_round_type"] == "Series A" and a3["last_round_date"] == "2022-05-04" and a3["linkedin_miss_reason"] == "no_linkedin_url"
    assert a3["tech_stack"] == "Contentful;Java" and a3["tech_source"] == "tomba"  # no record -> the tech-stack lookup fills


def test_tech_stale_split_when_dates_exist():
    old = int((time.time() - 400 * 86400) * 1000)
    t, src = e.tech_names({"raw": {"data": [{"name": "jQuery", "last_detected": old}, {"name": "React", "last_seen": time.strftime("%Y-%m-%d")}]}}, {})
    assert src == "tomba" and t["jQuery"] == old and t["React"] > old
    use_fakes(treg=lambda ep, params, method="POST": {"raw": {"data": [{"name": "jQuery", "last_detected": old}, {"name": "React"}]}} if ep == "tomba.companies.tech_stack"
              else routed({"name": "Acme", "domain": "acme.com"}, "x") if ep == "treg.companies.enrich" else fake_treg(ep, params, method))
    a, _ = e.enrich_domain("acme.com", ["vp sales"], 5)
    assert a["tech_stack"] == "React" and a["tech_stale"] == "jQuery" and a["tech_last_detected"] == time.strftime("%Y-%m-%d", time.gmtime(old / 1000))


def test_email_statuses_and_offdomain_routing():
    unverified = routed({"email": "ann@acme.com"}, "blitzapi.people.email.find")  # the free/flash route finds, never checks
    use_fakes(treg=lambda ep, params, method="POST": copy.deepcopy(unverified) if ep == "treg.people.email.find" else fake_treg(ep, params, method))
    _, ps = e.enrich_domain("acme.com", ["vp sales"], 1)
    assert ps[0]["email_status"] == "unverified" and ps[0]["email_miss_reason"] == "status_unverified" and ps[0]["email_catch_all"] is False
    catch = routed({"email": "ann@acme-old.com", "verified": True}, "x", {"verification": {"verdict": "catch_all"}})
    mxs = []
    use_fakes(treg=lambda ep, params, method="POST": copy.deepcopy(catch) if ep == "treg.people.email.find" else fake_treg(ep, params, method),
              mx=lambda d: (mxs.append(d), {"raw": {"status": "ok", "seg_vendor": "none", "mailbox_provider": "microsoft", "mx_hosts": "x"}} if d != "acme.com" else MX_OK)[1])
    _, ps = e.enrich_domain("acme.com", ["vp sales"], 1)
    assert ps[0]["email_status"] == "catch_all" and ps[0]["email_catch_all"] is True and "email_miss_reason" not in ps[0]  # a catch-all hit is found, not proven deliverable
    assert ps[0]["email_domain"] == "acme-old.com" and ps[0]["mx_provider"] == "microsoft" and ps[0]["mx_security_gateway"] is False and mxs[-1] == "acme-old.com"
    bad = routed({"email": "ann@acme.com", "verified": False}, "x")
    use_fakes(treg=lambda ep, params, method="POST": copy.deepcopy(bad) if ep == "treg.people.email.find" else fake_treg(ep, params, method))
    _, ps = e.enrich_domain("acme.com", ["vp sales"], 1)
    assert ps[0]["email_status"] == "invalid" and ps[0]["email_miss_reason"] == "status_invalid"
    miss = routed({"email": None}, "x")
    use_fakes(treg=lambda ep, params, method="POST": copy.deepcopy(miss) if ep == "treg.people.email.find" else fake_treg(ep, params, method))
    _, ps = e.enrich_domain("acme.com", ["vp sales"], 1)
    assert ps[0]["email_miss_reason"] == "no_email" and "email" not in ps[0]


def test_people_dedupe_limit_and_alias_fallback():
    use_fakes()
    e.LEADS = LEADS
    many = routed({"people": [PERSON("Ann Lee", "https://www.linkedin.com/in/annlee", "VP Sales"), PERSON("Ann Lee", "https://www.linkedin.com/in/AnnLee/", "VP Sales"),
                              {"name": "Bob Ray", "title": "VP Sales", "profile_url": "N/A"}, {"name": "Cy Do", "title": "VP Sales"}]}, "x")
    use_fakes(treg=lambda ep, params, method="POST": copy.deepcopy(many) if ep == "treg.people.search" and params.get("title") else fake_treg(ep, params, method))
    a, ps = e.enrich_domain("acme.com", ["vp sales"], 2)
    assert a["title_matches"] == 2 and [p["id"] for p in ps] == ["https://www.linkedin.com/in/annlee", "acme.com|Bob|Ray"] and ps[1]["linkedin_url"] is None
    # nobody under the input domain -> the record's website domain is tried; email and mobile are keyed by that alias; misses carry reasons
    seen = []
    def alias_treg(ep, params, method="POST"):
        if ep == "treg.companies.enrich":
            c = copy.deepcopy(COMPANY); c["output"]["website"] = "https://acme-old.com/"; return c
        if ep == "treg.people.search":
            seen.append(params["company_domain"]); return copy.deepcopy(LEADS) if params["company_domain"] == "acme-old.com" and params.get("title") else routed({"people": []}, "x")
        if ep in ("treg.people.email.find", "treg.people.phone.find"):
            seen.append(ep.split(".")[2] + ":" + params["domain"]); return routed({"email": None, "phone": None}, "x")
        return fake_treg(ep, params, method)
    use_fakes(treg=alias_treg)
    a4, ps4 = e.enrich_domain("acme.com", ["vp sales"], 5, mobile=True)
    assert seen == ["acme.com", "acme.com", "acme-old.com", "email:acme-old.com", "phone:acme-old.com"], seen
    assert a4["title_matches"] == 1 and ps4[0]["source"] == "treg:acme-old.com" and "people_miss_reason" not in a4 and a4["titles_miss_reason"] == "no_titles"
    assert ps4[0]["email_miss_reason"] == "no_email" and ps4[0]["mobile_miss_reason"] == "no_mobile" and ps4[0]["mobile_checked"] is True and "mobile" not in ps4[0]


def test_misses_carry_reasons():
    use_fakes(treg=lambda ep, params, method="POST": {"error": "treg_402"}, mx=lambda d: {"error": "dns_lifetimetimeout"})
    a, ps = e.enrich_domain("z.com", ["ceo"], 5)
    assert a["seg_miss_reason"] == "dns_lifetimetimeout" and "seg_vendor" not in a
    assert a["company_miss_reason"] == a["funding_miss_reason"] == a["tech_miss_reason"] == a["jobs_miss_reason"] == a["titles_miss_reason"] == a["people_miss_reason"] == "treg_402"
    assert a["linkedin_miss_reason"] == "no_linkedin_url" and ps == [] and a["title_matches"] == 0 and a["treg_usd"] == 0
    use_fakes(treg=lambda ep, params, method="POST": routed({"name": None}, "x") if ep == "treg.companies.enrich" else routed({"people": [], "jobs": []}, "x") if ep.startswith("treg.") else {"raw": {"fundingRounds": []}})
    a, _ = e.enrich_domain("z.com", ["ceo"], 5)
    assert a["company_miss_reason"] == a["funding_miss_reason"] == "no_company_match" and a["jobs_miss_reason"] == "no_jobs" and a["people_miss_reason"] == "no_people"
    # funding: undisclosed amounts make the total unknown; a full page is flagged; a 0 total in the record never falls back
    rounds, page = [{"announcedOn": "2020-02-25T00:00:00.000Z", "moneyRaised": 306066, "stage": "Seed"}, {"stage": "Series B"}], {}
    nofund = copy.deepcopy(COMPANY); del nofund["output"]["funding_total"]
    use_fakes(treg=lambda ep, params, method="POST": copy.deepcopy(nofund) if ep == "treg.companies.enrich" else {"raw": {"fundingRounds": rounds} | page} if ep.startswith("aviato") else fake_treg(ep, params, method))
    a, _ = e.enrich_domain("acme.com", ["ceo"], 5)
    assert a["funding_total_usd"] is None and a["funding_miss_reason"] == "undisclosed_amounts" and a["last_round_type"] == "Seed"
    rounds[:] = [{"announcedOn": "2010-01-01T00:00:00.000Z", "moneyRaised": 1}] * 20
    a, _ = e.enrich_domain("acme.com", ["ceo"], 5)
    assert a["funding_total_usd"] == 20 and a["funding_miss_reason"] == "possibly_partial:20_rounds"  # no total on the page: a full page is suspect
    page.update(pages=2, totalResults=22)  # live shape: totalResults says whether the page is the whole history
    a, _ = e.enrich_domain("acme.com", ["ceo"], 5)
    assert a["funding_miss_reason"] == "possibly_partial:20_rounds"
    rounds[:] = rounds[:3]; page.update(pages=1, totalResults=3)
    a, _ = e.enrich_domain("acme.com", ["ceo"], 5)
    assert a["funding_total_usd"] == 3 and "funding_miss_reason" not in a
    page.update(pages=2, totalResults=5)
    a, _ = e.enrich_domain("acme.com", ["ceo"], 5)
    assert a["funding_miss_reason"] == "possibly_partial:3_rounds"
    zero = copy.deepcopy(COMPANY); zero["output"]["funding_total"] = 0
    use_fakes(treg=lambda ep, params, method="POST": copy.deepcopy(zero) if ep == "treg.companies.enrich" else (_ for _ in ()).throw(AssertionError("no fallback on 0")) if ep.startswith("aviato") else fake_treg(ep, params, method))
    a, _ = e.enrich_domain("acme.com", ["ceo"], 5)
    assert a["funding_total_usd"] == 0 and a["funding_source"] == "treg"


def test_through_ledger_stamps_domain_and_freshness():
    _through_ledger()


def _through_ledger():
    e.RAW.clear()
    use_fakes(treg=lambda ep, params, method="POST": e.cached("treg", ep, params, lambda k: fake_treg(ep, params, method) | {"_cost": 0.001}))
    a7, ps7 = e.enrich_domain("acme.com", ["vp sales"], 5)
    assert {r["domain"] for r in e.RAW} == {"acme.com"} and {r["tool"] for r in e.RAW} >= {"treg.companies.enrich", "treg.people.search", "treg.people.email.find", "treg.companies.jobs"}
    assert a7["last_enriched_at"] == e.iso(max(ts for _, _, _, ts in e.SPENT if ts)) and a7["data_as_of"] == a7["last_enriched_at"][:10]
    assert ps7[0]["last_enriched_at"] == a7["last_enriched_at"] and e.CUR_DOMAIN is None and a7["treg_usd"] == 0.005  # enrich, jobs, 2 people searches, 1 email
    a8, _ = e.enrich_domain("acme.com", ["vp sales"], 5)
    assert a8["treg_usd"] == 0.005 and e.SPENT[-1][2] is True  # a rerun replays every call; the row still shows what its data cost
    return a7, ps7


def test_db_write_shapes():
    a7, ps7 = _through_ledger()
    assert e.db_upsert("companies", [{"domain": "x"}], "domain") == 0
    writes = []
    real_upsert, e.db_upsert = e.db_upsert, lambda table, rows, on_conflict: (writes.append((table, rows, on_conflict)), len(rows))[1]
    e.RAW[:] = [{"cache_key": "k1", "domain": "acme.com", "tool": "t"}, {"cache_key": "k1", "domain": "acme.com", "tool": "t"}, {"cache_key": "k2", "domain": None, "tool": "x"}]
    assert e.db_write([a7 | {"tech_stale": "", "junk": 1}], ps7, "r1") == "companies 1, people 1, raw 2"
    assert [w[0] for w in writes] == ["companies", "people", "raw_responses"] and [w[2] for w in writes] == ["domain", "id", "cache_key"]
    crow = writes[0][1][0]; assert set(crow) == (set(e.ACCOUNT_COLS) | {"last_enriched_at", "run_id"}) - e.DB_HIDE and crow["tech_stale"] is None and crow["run_id"] == "r1"
    prow = writes[1][1][0]; assert set(prow) == (set(e.PEOPLE_COLS) | {"id", "last_enriched_at", "run_id"}) - e.DB_HIDE and prow["domain"] == "acme.com"
    assert "funding_source" not in crow and "treg_usd" not in crow and "source" not in prow  # provider names never reach the demo tables
    assert [r["cache_key"] for r in writes[2][1]] == ["k1", "k2"] and writes[2][1][0]["run_id"] == "r1"
    # without --mobile the mobile columns are not sent at all; an inconclusive mobile row goes out without them even on a --mobile run
    writes.clear()
    e.db_write([a7, a7 | {"domain": "acme-old.com"}], ps7 + [ps7[0] | {"domain": "acme-old.com"}], "r2", mobile=False)
    prow = writes[1][1]; assert len(prow) == 1 and not (set(prow[0]) & set(e.MOBILE_COLS))
    writes.clear()
    e.db_write([a7], [ps7[0] | {"mobile_checked": False}, ps7[0] | {"id": "li/x", "mobile": "+1"}], "r3", mobile=True)
    assert [set(w[1][0]) & set(e.MOBILE_COLS) != set() for w in writes if w[0] == "people"] == [True, False] and writes[1][1][0]["id"] == "li/x"
    e.db_upsert = real_upsert


def test_csv_and_main():
    use_fakes()
    a9, ps9 = e.enrich_domain("acme.com", ["vp sales"], 5)
    d = tempfile.mkdtemp()
    e.write_csvs([a9 | {"junk": 1}], ps9, d)
    head = Path(d, "accounts.csv").read_text().splitlines()
    assert head[0] == ",".join(e.ACCOUNT_COLS) and head[1].startswith("acme.com,treg:getleadsio.companies.enrich,Acme,")
    # a wrong header exits before any network call and leaves prior outputs alone; --out-dir is created; a domain that raises still yields a row
    out = Path(tempfile.mkdtemp()); Path(out, "accounts.csv").write_text("keep")
    Path(out, "bad.csv").write_text("website\nacme.com\n"); Path(out, "in.csv").write_text("domain\nacme.com\nboom.com\n")
    real_enrich, e.enrich_domain = e.enrich_domain, lambda d, *a, **k: (a9, ps9) if d == "acme.com" else (_ for _ in ()).throw(KeyError("shape"))
    sys.argv = ["enrich", "--input", str(out / "bad.csv"), "--titles", "ceo", "--out-dir", str(out)]
    try: e.main(); assert False
    except SystemExit as ex: assert "domain" in str(ex) and Path(out, "accounts.csv").read_text() == "keep"
    sys.argv = ["enrich", "--input", str(out / "in.csv"), "--titles", "ceo", "--out-dir", str(out / "nested" / "dir"), "--no-db", "--free-only", "--max-spend", "0.5"]
    e.main()
    assert e.FREE_ONLY is True and e.MAX_SPEND == 0.5
    lines = Path(out, "nested", "dir", "accounts.csv").read_text().splitlines()
    assert len(lines) == 3 and lines[1].startswith("acme.com,") and lines[2].startswith("boom.com,") and "exception:KeyError" in lines[2]
    e.enrich_domain, e.FREE_ONLY, e.MAX_SPEND = real_enrich, False, None
    # --dry-run plans every treg call and touches no network
    e.treg, e.mail_gateway, e.linkedin_from_site = real_treg, lambda d: MX_OK, lambda d: {"slug": None}
    e.CACHE.clear(); e.PLANNED.clear(); e.CACHE_PATH = Path(tempfile.mkdtemp()) / "calls.jsonl"
    sys.argv = ["enrich", "--input", str(out / "in.csv"), "--titles", "ceo", "--out-dir", str(out), "--dry-run", "--limit", "1"]
    e.main()
    assert e.PLANNED == ["treg:treg.companies.enrich", "treg:aviato.companies.funding_rounds", "treg:tomba.companies.tech_stack", "treg:treg.companies.jobs", "treg:treg.people.search", "treg:treg.people.search"], e.PLANNED
    e.DRY = False


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
    print("ok")
