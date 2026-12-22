# Account Enrichment Pipeline

Give it a CSV of company domains and the job titles you sell to. It returns one row of company intel per domain, including which email security gateway sits in front of the inbox, and one row per matching decision-maker with a verified work email, at a few cents per account. Every paid lookup goes through one [treg](https://treg.to) account instead of a key per vendor. It never pays twice for the same data, and can mirror everything into a Postgres database.

```
domains.csv + "VP Sales,Chief Revenue,Founder,CEO"
        │
        ▼
   accounts.csv   one row per company: identity, size & growth, revenue, funding, tech stack, hiring, titles
   people.csv     one row per contact: name, title, profile URL, verified email, mail provider
   (optional)     the same rows plus every raw treg response, upserted into a Postgres database
```

## What you get

**Per company** (accounts.csv, one row per input domain)

| Group | Columns |
|---|---|
| Identity | company_name, website, linkedin_url, description, industry, categories, company_type, hq, country, founded_year (tagline and specialities only when the routed provider carries them) |
| Mail routing | seg_vendor (security gateway in front of the inbox: proofpoint, mimecast, barracuda, cisco, ... or none), mailbox_provider (google, microsoft, zoho, other), mx_hosts |
| Size & growth | employee_count or employee_count_range (whichever the provider gives), headcount_growth_12m_pct, linkedin_followers |
| Revenue & funding | revenue_estimate_low_usd, revenue_estimate_high_usd, funding_total_usd, last_round_type, last_round_amount_usd, last_round_date, investors |
| Tech stack | tech_stack (current), tech_stale (not seen in 180 days, only when the source dates its detections), tech_last_detected, tech_source |
| Hiring | jobs_total (open postings, last 30 days), job_titles (newest first), jobs_newest_posted |
| People | titles_at_company (every title found, your targets first), title_matches |
| Freshness & cost | data_as_of (oldest fetch behind the row), per-step *_miss_reason, treg_usd (what the row's data cost, cache hits included) |

**Per contact** (people.csv, up to `--max-people` per company)

| Group | Columns |
|---|---|
| Person | first_name, last_name, title, linkedin_url, source |
| Email | email, email_status (valid / catch_all / invalid / unverified), email_domain, email_verified_at |
| Mail routing | mx_provider, mx_security_gateway (true when a gateway sits in front), mx_gateway_type, all from DNS on the email's own domain |
| Mobile (`--mobile` only) | mobile, mobile_cc, mobile_status (line type), mobile_source |

Rows are never dropped. Every step that comes back empty leaves a `*_miss_reason` saying why (`no_jobs`, `no_email`, `domain_mismatch:notion.com`, `status_invalid`, `treg_402`, ...). `treg_402` means the call was refused by its cost ceiling before any provider was asked and nothing was charged; `treg_422` means the router rejected an input or had no candidate. An email whose status is not `valid` or a catch-all is kept for the record but carries `email_miss_reason=status_<x>`, so filter on that before outreach. `email_catch_all` is true when the domain accepts any address, so a catch-all hit is found but not proven deliverable. Company records the router returns for a different domain are quarantined: only the miss reason is kept (notion.so comes back as notion.com, for example). `funding_miss_reason=possibly_partial:20_rounds` means the total is real but the provider page was full, so later rounds may be missing. For people, `last_enriched_at` is the newest fetch among the lookups the current run used (people search, email, optional mobile); it can move backwards on a cached or partial rerun and does not date every stored value. Use `email_verified_at` for email freshness.

## Example output

Illustrative values for a fictional company.

accounts.csv

| column | value |
|---|---|
| domain | acme.io |
| company_name | Acme |
| industry | Software Development |
| employee_count_range | 201-500 |
| headcount_growth_12m_pct | 12.4 |
| revenue_estimate_low_usd / high | 20000000 / 50000000 |
| funding_total_usd | 31500000 |
| last_round_type / amount / date | Series B / 22000000 / 2025-03-14 |
| seg_vendor / mailbox_provider | proofpoint / microsoft |
| tech_stack | React;Next.js;Amazon CloudFront;Google Tag Manager;HubSpot;... |
| jobs_total | 14 |
| job_titles | Enterprise Account Executive;SDR Manager;Head of Demand Generation;... |
| jobs_newest_posted | 2026-09-23 |
| titles_at_company | Founder & CEO;VP Sales;Chief Revenue Officer;Account Executive;... |
| title_matches | 3 |
| data_as_of | 2026-09-24 |

people.csv

| first_name | last_name | title | email | email_status | mx_provider | mx_security_gateway |
|---|---|---|---|---|---|---|
| Jane | Doe | VP Sales | jane@acme.io | valid | microsoft 365 | true |
| Raj | Patel | Chief Revenue Officer | raj@acme.io | valid | microsoft 365 | true |

## The pipeline

Nine steps per domain, cheapest first. Each later step overwrites what an earlier one guessed. Every paid step is one treg catalog call; the id in the last column is what the ledger and `raw_responses` record.

```
 1. mail routing (DNS)       free   MX records -> security gateway vendor + mailbox provider, before any paid step   local, gateway-map.json
 2. company record           paid   identity, size, growth, revenue, funding total, technologies when carried      treg.companies.enrich
    └─ funding fallback      paid   funding rounds by website, only when step 2 has no funding total               aviato.companies.funding_rounds
 3. LinkedIn URL resolution  free   homepage footer link > the company record                                       local
 4. tech stack               paid   technology names; skipped when step 2 already carried them                      tomba.companies.tech_stack
 5. job postings             paid   open postings for the domain, last 30 days, titles, newest date                treg.companies.jobs
 6. titles at company        free*  every title treg's people providers list under the domain, your targets first  treg.people.search
 7. people search            free*  contacts matching your titles; tries the record's website domain when the input domain is empty   treg.people.search
 8. email finder             paid   work email, checked by the Pro route; billed only on a hit                      treg.people.email.find
 9. mobile finder            paid   number per contact, only with --mobile; the Pro route returns only a number that matches the name   treg.people.phone.find
```

\* the people search routes to providers priced at $0 first; treg bills about $1.77 per 1K successes when it has to go further.

Every call carries `X-Treg-Route-Max-Cost`, a per-call ceiling treg enforces before asking a provider (the `TREG_COST` table in `enrich.py`: $0.05 for the routed company, jobs, people and email calls, $0.02 for funding rounds and tech stack, $0.50 for a mobile). A call that would cost more is refused with `treg_402` and nothing is charged. `--max-spend USD` adds a run-level cap on top: once the run has spent it, remaining live calls carry `spend_cap`. A missing or exhausted treg account does not stop the run; the affected columns carry a miss reason.

## Cost

Measured 2026-12-22 on five real domains (stripe.com, notion.so, gong.io, hubspot.com, zapier.com), titles "VP Sales, Chief Revenue", `--free-only`, charges read from treg's receipts. Reruns from cache are free.

| Step | treg id | Calls | Answered | Charged |
|---|---|---|---|---|
| company record | treg.companies.enrich | 5 | 5 (4 kept, notion.so quarantined as notion.com) | $0.0000 |
| funding fallback | aviato.companies.funding_rounds | 5 | 0, refused by the $0.001 ceiling (list price $0.01 per success) | $0.0000 |
| tech stack | tomba.companies.tech_stack | 5 | 0, refused by the $0.001 ceiling (list price $0.0089 per call) | $0.0000 |
| job postings | treg.companies.jobs | 5 | 0, refused by the $0.001 ceiling (no free tier; about $0.01 per success, p90 $0.07) | $0.0000 |
| titles + people | treg.people.search | 10 | 9 with rows, 1 empty (zapier.com, no title match) | $0.0000 |
| email finder | treg.people.email.find | 9 | 8 emails: 4 valid, 2 unverified, 2 invalid; 1 refused (treg_422, a placeholder profile URL, now dropped before the call) | $0.0000 |
| mail routing | DNS | 5 | 4 (notion.so has no MX) | free |

So the free tier (30 calls a day on each of the three routed ids) covered the full card minus funding, tech and jobs at $0.

**Measured paid run, 2026-12-22.** Same five domains and titles, `--max-people 2 --max-spend 1`, no `--free-only`. The company, people and email calls replayed from the free run's ledger, so the live calls were the three paid-only steps. Charges below are treg's receipts (`x-treg-cost-micro`), matched call for call against `treg calls`.

| Step | treg id | Calls | Answered | Rows | Charged |
|---|---|---|---|---|---|
| company record | treg.companies.enrich | 5 | 5 from cache (4 kept, notion.so quarantined) | 4 companies | $0.0000 |
| funding fallback | aviato.companies.funding_rounds | 5 | 4 (notion.so 404, nothing charged) | 35 rounds, 30 with an amount; totals on 2, last round on 4, `undisclosed_amounts` on 2 | $0.0400 ($0.01 each) |
| tech stack | tomba.companies.tech_stack | 5 | 5 | 100 technologies (20 per domain, the page size; no detection dates) | $0.0445 ($0.0089 each) |
| job postings | treg.companies.jobs (served by hirebase.jobs.search) | 5 | 5 | 69 postings fetched of 216 open (163, 34, 8, 10, 1; fetch capped at 25) | $0.1035 ($0.0015 per posting returned: $0.0375, $0.0375, $0.012, $0.015, $0.0015) |
| titles + people | treg.people.search | 10 | 10 from cache | 224 titles; 5 contacts kept (2, 1, 1, 1, 0) | $0.0000 |
| email finder | treg.people.email.find | 5 | 5 from cache | 5 emails: 4 valid, 1 unverified | $0.0000 |
| mail routing | DNS | 6 | 5 (one extra for an off-domain email) | 5 | free |
| **total** | | **15 live, 31 cached** | | | **$0.1880** |

Per card: $0.0564, $0.0464, $0.0309, $0.0339, $0.0204, so about $0.04 for a fresh card with two checked contacts once the free tier is used up; the company, people and email steps would add about $0.001 to $0.005 each at list price. Jobs is the only step whose price scales with the answer, so a company with many open roles costs more than a quiet one. Each mobile is about $0.01 to $0.13 on a hit (catalog quote, not run here).

Every treg response is cached in `.cache/calls.jsonl`, keyed by the exact request and carrying its real charge. Re-running a list costs nothing. `--max-age DAYS` re-fetches only responses older than DAYS, which is the knob for a periodic refresh. `--dry-run` prints every call that would be made before you spend anything; steps that depend on an earlier result (email, mobile) are covered by the ceiling line rather than listed. `treg_usd` on each row is what the row's data cost to acquire, cache hits included; the run summary line is what this run actually spent.

## Quick start

```
treg login                      # or put TREG_API_KEY in .env (cp .env.example .env)
uv sync
uv run pytest -q                # offline self-check, no network
uv run python enrich.py --input sample.csv --titles "VP Sales,Chief Revenue" --dry-run
uv run python enrich.py --input sample.csv --titles "VP Sales,Chief Revenue" --free-only
uv run python enrich.py --input sample.csv --titles "VP Sales,Chief Revenue"
```

With `TREG_API_KEY` set the script calls `https://treg.to/call/<id>` directly; without it, it shells out to the logged-in `treg` CLI. Either way the credentials for every provider stay on treg's side.

Options: `--limit N` (first N domains), `--max-people N` (contacts per company, default 5), `--mobile` (mobile number per contact, off by default), `--free-only` (`:free` ids on the three routed calls that have a daily allowance and a $0.001 ceiling on everything, so a run can never spend; paid-only steps report `treg_402`), `--max-spend USD`, `--max-age DAYS`, `--out-dir DIR`, `--no-db`. `DEBUG=1` logs every call to stderr.

## Optional database

With `SUPABASE_URL` and `SUPABASE_SERVICE_KEY` in `.env`, every run also upserts three linked tables after writing the CSVs. Run `schema.sql` once in your project's SQL editor.

| Table | Key | Holds |
|---|---|---|
| companies | domain | the intel card, without provider names or cost columns, plus last_enriched_at |
| people | profile URL | the contact rows with email, mail routing and optional mobile, foreign key to companies |
| raw_responses | request hash | one row per treg call with the full JSON response, fetch time and real charge; re-fetching a step overwrites its row |

`last_enriched_at` is the time treg was actually called, not the time the CLI ran, so a cached rerun does not fake freshness. The database is a mirror: CSVs are written first and a database error never fails a run.

## Design rules

- Never pay twice: every response is cached with its real charge, errors and refusals are never cached, and changing a request re-bills only that request.
- Never drop a row: blanks always carry a reason.
- Cheapest source first, most trusted source last.
- Single module, no framework, three dependencies (`httpx`, `python-dotenv`, `dnspython`) plus `pytest` for the self-check. Python via `uv`.
- The gateway map (`gateway-map.json`) is data, not code: add an MX suffix there when a new gateway shows up as `unknown`.
- One credential: treg. Secrets live in `.env` only, or nowhere at all with `treg login`.
