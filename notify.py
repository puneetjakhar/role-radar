#!/usr/bin/env python3
"""
Score jobs via an LLM (llm_score.py: Claude if funded, else free Gemini/Groq), detect new ones, send emails.

Modes:
  python notify.py            -- email new jobs found since last run (runs every hour)
  python notify.py --daily    -- email full 24h summary report now (manual)
  python notify.py --daily-if-due -- send the 24h report once a day at 20:30 Amsterdam time:
                                     a run between 19:45 and 20:30 waits for 20:30, a later run
                                     the same evening sends it if it has not gone out yet
"""
import html, json, os, sys, smtplib, threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

BASE_DIR      = os.path.dirname(os.path.abspath(__file__))
JOBS_FILE     = os.path.join(BASE_DIR, 'crawled_jobs.json')
LINKEDIN_FILE = os.path.join(BASE_DIR, 'linkedin_jobs.json')
SEEN_FILE     = os.path.join(BASE_DIR, 'seen_jobs.json')
SCORE_FILE    = os.path.join(BASE_DIR, 'score_cache.json')
NOTES_FILE    = os.path.join(BASE_DIR, 'score_notes.json')   # url -> {fit, gap, by}; marks AI-scored jobs
DAILY_FILE     = os.path.join(BASE_DIR, 'daily_sent.json')   # {last: YYYY-MM-DD, Amsterdam date}
DAILY_AT       = (20, 30)                                    # Amsterdam local time, DST-aware
BACKFILL_LIMIT = int(os.environ.get('BACKFILL_LIMIT', '20'))
BACKFILL_SECONDS = 240

sys.path.insert(0, BASE_DIR)
import llm_score

SENDER_EMAIL  = os.environ.get('SENDER_EMAIL', '')
NOTIFY_EMAIL  = os.environ.get('NOTIFY_EMAIL', '')
# Extra recipients: comma-separated, from the NOTIFY_EMAIL_EXTRA secret (kept out of this public repo).
RECIPIENTS    = [e.strip() for e in (NOTIFY_EMAIL + ',' + os.environ.get('NOTIFY_EMAIL_EXTRA', '')).split(',') if e.strip()]
GMAIL_PASS    = os.environ.get('GMAIL_APP_PASSWORD', '')
DASHBOARD_URL = os.environ.get('DASHBOARD_URL', 'https://puneetjakhar.github.io/nl-jobs-dashboard/')
ANTHROPIC_KEY = os.environ.get('ANTHROPIC_API_KEY', '')

# ── Score cache ────────────────────────────────────────────────────────────────

_score_cache: dict = {}
_score_notes: dict = {}
_score_cache_lock = threading.Lock()

def _load_json(path):
    if os.path.exists(path):
        try:
            with open(path) as f:
                return json.load(f)
        except Exception:
            pass
    return {}

def _load_score_cache():
    global _score_cache, _score_notes
    _score_cache = _load_json(SCORE_FILE)
    _score_notes = _load_json(NOTES_FILE)

def _save_score_cache():
    with _score_cache_lock:
        with open(SCORE_FILE, 'w') as f:
            json.dump(_score_cache, f, indent=2)
        with open(NOTES_FILE, 'w') as f:
            json.dump(_score_notes, f, indent=1, ensure_ascii=False)

# ── Rule-based fallback ────────────────────────────────────────────────────────

SKILLS = [
    "java", "python", "spring boot", "spring", "microservices", "kubernetes", "k8s", "docker",
    "helm", "argocd", "terraform", "bicep", "ci/cd", "cicd", "kafka", "event-driven", "postgresql",
    "redis", "grpc", "fastapi", "aks", "azure", "aws", "gcp", "cloud", "platform", "devops", "sre",
    "observability", "prometheus", "grafana", "opentelemetry", "llm", "langgraph", "rag", "mcp",
    "langfuse", "agents", "backend", "software engineer", "platform engineer", "rest", "api",
    "distributed", "scalability", "fintech", "payments", "telecom", "oauth", "entra",
]

ROLE_MAP = {
    'senior software engineer': 30,
    'senior java':              30,
    'senior backend engineer':  28,
    'senior platform engineer': 28,
    'ai engineer':              26,
    'java engineer':            22,
    'software engineer':        20,
    'backend engineer':         18,
    'platform engineer':        18,
}

def _rule_score(job) -> int:
    title = ((job.get('job_title') or '') + ' ' +
             (job.get('notes') or '') + ' ' +
             (job.get('company') or '')).lower()
    desc  = (job.get('description') or '').lower()
    text  = title + ' ' + desc
    score = 0
    role_score = 0
    for role, pts in ROLE_MAP.items():
        if role in title:
            role_score = max(role_score, pts)
    score += role_score
    seen_skills = set()
    skill_pts = 0
    for s in SKILLS:
        if s not in seen_skills and s in text:
            skill_pts += 3
            seen_skills.add(s)
    score += min(skill_pts, 70)
    if 'principal' in title:
        score -= 10
    if any(m in title for m in ['engineering manager', 'head of', 'director', ' vp ', 'intern', 'junior', 'medior']):
        score -= 30
    if any(l in title for l in ['typescript', 'node', 'golang', ' go ', 'rust', 'php', 'kotlin', 'scala', 'frontend', 'front-end', 'mobile', 'ios', 'android']):
        score -= 25
    if job.get('visa_support') is False:
        score -= 20
    if job.get('relocation_support') is False:
        score -= 10
    if any(p in text for p in ['dutch speaking', 'dutch language', 'dutch required', 'fluent in dutch',
                               'dutch is required', 'vloeiend nederlands', 'taal: nederlands']):
        score -= 30
    if any(p in text for p in ['do not sponsor', "don't sponsor", 'no visa sponsorship', 'not able to sponsor',
                               'unable to sponsor', 'eu work authorization', 'right to work in the netherlands']):
        score -= 30
    return min(max(score, 0), 99)

# ── AI scorer ──────────────────────────────────────────────────────────────────

# The full candidate profile comes from the CANDIDATE_PROFILE secret, so personal details stay out
# of this public repo. The fallback below is generic and only used if the secret is missing.
DEFAULT_PROFILE = """The candidate is a Staff Software Engineer with 8 years of backend and platform engineering
(Java and Spring Boot first, plus Python, Kafka, Kubernetes, Azure, AWS, Terraform, LLM agents),
living in the Netherlands and needing an IND recognised sponsor for a Highly Skilled Migrant permit.
Targets: Senior/Staff backend, platform, SRE or AI platform engineer roles. Not a fit: people-manager,
front-end, mobile, QA or data roles; TypeScript/Node, Go or Rust as the main language.
Score 0-25 for: explicit Dutch requirement, explicit no visa sponsorship, wrong function.
Penalise: salary below EUR 5,942/month (HSM minimum), JD written in Dutch, 10+ years required."""
CANDIDATE_PROFILE = os.environ.get('CANDIDATE_PROFILE', '').strip() or DEFAULT_PROFILE

def _ai_score(job):
    """Return (score 0-99, notes dict) from the LLM chain, or (None, None) if no provider answered."""
    title    = job.get('job_title') or ''
    company  = job.get('company') or ''
    location = job.get('location') or ''
    full     = job.get('description') or ''
    # Keep the start and the end: language and visa rules often sit at the bottom of an ad.
    desc     = full if len(full) <= 4000 else full[:2800] + '\n[...]\n' + full[-1200:]

    prompt = f"""Score this job opportunity for the candidate on a scale of 0-100.

Job title: {title}
Company: {company}
Location: {location}
Description: {desc or '(no description available)'}

Respond with only a JSON object:
{{"score": <integer 0-100>, "fit": "<why it matches, max 8 words>", "gap": "<why it may not match, max 8 words, or 'none'>"}}"""

    data, by = llm_score.ask_json(CANDIDATE_PROFILE, prompt)
    if not data:
        return None, None
    try:
        score = max(0, min(99, int(data['score'])))
    except (KeyError, TypeError, ValueError):
        return None, None
    notes = {'fit': llm_score.short(data.get('fit')), 'gap': llm_score.short(data.get('gap')), 'by': by}
    return score, notes

def calc_match(job) -> int:
    url = job.get('job_url') or job.get('url') or ''
    with _score_cache_lock:
        if url and url in _score_cache and url in _score_notes:
            return _score_cache[url]

    score, notes = _ai_score(job) if llm_score.available() else (None, None)
    if score is None:
        # Rule scores are a stopgap and are not cached, so the job is rescored by AI
        # once a provider answers. Keep an older cached score if there is one.
        with _score_cache_lock:
            if url and url in _score_cache:
                return _score_cache[url]
        return _rule_score(job)

    if url:
        with _score_cache_lock:
            _score_cache[url] = score
            _score_notes[url] = notes
    return score

def score_jobs_parallel(jobs: list) -> list[tuple]:
    results = []
    with ThreadPoolExecutor(max_workers=3) as executor:
        future_to_job = {executor.submit(calc_match, j): j for j in jobs}
        for future in as_completed(future_to_job):
            job = future_to_job[future]
            try:
                score = future.result()
            except Exception as e:
                print(f'  ⚠ Score error: {e}')
                score = _rule_score(job)
            results.append((job, score))
    return sorted(results, key=lambda x: x[1], reverse=True)

# ── Seen-jobs store ────────────────────────────────────────────────────────────

def load_seen():
    if os.path.exists(SEEN_FILE):
        with open(SEEN_FILE) as f:
            return json.load(f)
    return {}

def save_seen(seen: dict):
    with open(SEEN_FILE, 'w') as f:
        json.dump(seen, f, indent=2)

def load_all_jobs():
    jobs = []
    for path in [JOBS_FILE, LINKEDIN_FILE]:
        if os.path.exists(path):
            with open(path) as f:
                jobs.extend(json.load(f))
    return jobs

# ── Email builder ──────────────────────────────────────────────────────────────

def match_color(pct):
    if pct >= 75: return '#22c55e'
    if pct >= 55: return '#f59e0b'
    return '#94a3b8'

def build_rows(scored):
    rows = ''
    for job, pct in scored:
        url   = job.get('job_url') or job.get('url') or job.get('careers_url') or '#'
        title = job.get('job_title') or 'Unknown'
        co    = job.get('company') or ''
        loc   = job.get('location') or 'Netherlands'
        date  = job.get('date_posted') or ''
        color = match_color(pct)
        notes = _score_notes.get(job.get('job_url') or job.get('url') or '')
        if notes:
            gap = notes.get('gap') or ''
            why = (f'<span style="color:#16a34a">✓ {html.escape(notes.get("fit") or "")}</span>'
                   + (f' &nbsp;<span style="color:#dc2626">✗ {html.escape(gap)}</span>'
                      if gap and gap.lower() not in ('none', 'n/a', '-') else ''))
        else:
            why = '<span style="color:#94a3b8">Keyword score (AI scoring unavailable)</span>'
        rows += (
            f'<tr>'
            f'<td style="padding:9px 8px;border-bottom:1px solid #e2e8f0;text-align:center">'
            f'<span style="background:{color};color:#fff;border-radius:12px;padding:3px 9px;font-weight:600;font-size:13px">{pct}%</span></td>'
            f'<td style="padding:9px 8px;border-bottom:1px solid #e2e8f0">'
            f'<a href="{url}" style="color:#2E74B5;text-decoration:none;font-weight:600">{title}</a>'
            f'<div style="font-size:12px;margin-top:3px">{why}</div></td>'
            f'<td style="padding:9px 8px;border-bottom:1px solid #e2e8f0;color:#475569">{co}</td>'
            f'<td style="padding:9px 8px;border-bottom:1px solid #e2e8f0;color:#64748b;font-size:12px">{loc}</td>'
            f'<td style="padding:9px 8px;border-bottom:1px solid #e2e8f0;color:#94a3b8;font-size:12px">{date}</td>'
            f'<td style="padding:9px 8px;border-bottom:1px solid #e2e8f0;text-align:center">'
            f'<a href="{url}" style="background:#2E74B5;color:#fff;padding:4px 12px;border-radius:6px;text-decoration:none;font-size:12px;white-space:nowrap">Apply</a></td>'
            f'</tr>'
        )
    return rows

SOURCE_ORDER = ['LinkedIn', 'Company career pages', 'Indeed']

def job_source(job) -> str:
    url = (job.get('job_url') or job.get('url') or '').lower()
    src = (job.get('source') or '').lower()
    if 'linkedin.com' in url or src == 'linkedin':
        return 'LinkedIn'
    if 'indeed.' in url or src == 'indeed':
        return 'Indeed'
    return 'Company career pages'

def group_by_source(scored):
    """[(section name, [(job, score), ...] sorted by score desc), ...], empty sections skipped."""
    groups = {name: [] for name in SOURCE_ORDER}
    for job, pct in scored:
        groups[job_source(job)].append((job, pct))
    return [(name, sorted(g, key=lambda x: x[1], reverse=True)) for name, g in groups.items() if g]

def build_email(heading, subheading, scored):
    def _table(group):
        rows = build_rows(group)
        return f'''      <table style="width:100%;border-collapse:collapse">
        <thead>
          <tr style="background:#f1f5f9">
            <th style="padding:9px 8px;text-align:left;font-size:11px;color:#64748b;font-weight:600;text-transform:uppercase">Match</th>
            <th style="padding:9px 8px;text-align:left;font-size:11px;color:#64748b;font-weight:600;text-transform:uppercase">Role</th>
            <th style="padding:9px 8px;text-align:left;font-size:11px;color:#64748b;font-weight:600;text-transform:uppercase">Company</th>
            <th style="padding:9px 8px;text-align:left;font-size:11px;color:#64748b;font-weight:600;text-transform:uppercase">Location</th>
            <th style="padding:9px 8px;text-align:left;font-size:11px;color:#64748b;font-weight:600;text-transform:uppercase">Posted</th>
            <th></th>
          </tr>
        </thead>
        <tbody>{rows}</tbody>
      </table>'''
    sections = ''.join(
        f'<h2 style="margin:22px 0 8px;font-size:16px;color:#2E74B5">{name} '
        f'<span style="color:#94a3b8;font-weight:400">({len(g)})</span></h2>' + _table(g)
        for name, g in group_by_source(scored)
    )
    header_col = '#2E74B5'
    return f'''<!DOCTYPE html>
<html><head><meta charset="utf-8"></head>
<body style="font-family:-apple-system,BlinkMacSystemFont,Segoe UI,sans-serif;background:#f8fafc;margin:0;padding:20px">
  <div style="max-width:840px;margin:0 auto;background:#fff;border-radius:12px;overflow:hidden;box-shadow:0 2px 8px rgba(0,0,0,0.08)">
    <div style="background:{header_col};padding:22px 28px">
      <h1 style="margin:0;color:#fff;font-size:20px">{heading}</h1>
      <p style="margin:5px 0 0;color:#dbeafe;font-size:13px">{subheading}</p>
    </div>
    <div style="padding:20px 28px">
      <a href="{DASHBOARD_URL}" style="display:inline-block;background:{header_col};color:#fff;padding:8px 20px;border-radius:8px;text-decoration:none;font-weight:600;margin-bottom:20px">Open Dashboard</a>
{sections}
    </div>
  </div>
</body></html>'''

def scored_by(scored) -> str:
    """'Scored by gemini-3.5-flash' style label from the providers that scored these jobs."""
    used = {}
    for j, _ in scored:
        n = _score_notes.get(j.get('job_url') or j.get('url') or '')
        if n:
            used[n.get('by') or 'AI'] = used.get(n.get('by') or 'AI', 0) + 1
    if not used:
        return 'Keyword scores (AI unavailable)'
    return 'Scored by ' + ', '.join(sorted(used, key=used.get, reverse=True))

def send_email(subject, html_body):
    if not (GMAIL_PASS and SENDER_EMAIL and RECIPIENTS):
        print('GMAIL_APP_PASSWORD / SENDER_EMAIL / NOTIFY_EMAIL not set, skipping email')
        return
    msg = MIMEMultipart('alternative')
    msg['Subject'] = subject
    msg['From']    = SENDER_EMAIL
    msg['To']      = ', '.join(RECIPIENTS)
    msg.attach(MIMEText(html_body, 'html'))
    with smtplib.SMTP_SSL('smtp.gmail.com', 465) as smtp:
        smtp.login(SENDER_EMAIL, GMAIL_PASS)
        refused = smtp.sendmail(SENDER_EMAIL, RECIPIENTS, msg.as_string())
    # Public logs: show only a masked form of each address.
    mask = lambda e: e[:2] + '***@' + e.split('@')[-1]
    print(f'Email sent: {subject} | to {len(RECIPIENTS) - len(refused)}/{len(RECIPIENTS)}: '
          + ', '.join(mask(r) for r in RECIPIENTS if r not in refused))
    if refused:
        print('Refused recipients: ' + ', '.join(mask(r) for r in refused))

# ── Modes ──────────────────────────────────────────────────────────────────────

def run_hourly(all_jobs, seen):
    now_iso = datetime.now(timezone.utc).isoformat()
    new_jobs = [j for j in all_jobs if (j.get('job_url') or j.get('url')) and
                (j.get('job_url') or j.get('url')) not in seen]
    if not new_jobs:
        print(f'No new jobs (tracking {len(seen)} seen)')
        return seen

    print(f'Scoring {len(new_jobs)} new jobs via LLM chain...')
    scored = score_jobs_parallel(new_jobs)
    _save_score_cache()

    print(f'{len(scored)} new jobs found:')
    for j, pct in scored[:10]:
        print(f'  {pct}% | {j.get("job_title")} @ {j.get("company")}')

    now_str = datetime.now(timezone.utc).strftime('%b %d %H:%M')
    html = build_email(
        f'{len(scored)} new job{"s" if len(scored) != 1 else ""} found',
        f'{scored_by(scored)} · Crawled at {now_str} UTC',
        scored,
    )
    send_email(f'{len(scored)} new NL jobs | {now_str} UTC', html)

    for j, _ in scored:
        url = j.get('job_url') or j.get('url')
        if url:
            seen[url] = now_iso
    return seen

def run_daily(all_jobs, seen):
    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
    jobs_24h = [
        j for j in all_jobs
        if (j.get('job_url') or j.get('url')) and
        (j.get('job_url') or j.get('url')) in seen
        and datetime.fromisoformat(seen[j.get('job_url') or j.get('url')]).replace(tzinfo=timezone.utc) >= cutoff
    ]
    if not jobs_24h:
        print('No jobs seen in last 24h for daily report')
        return

    print(f'Scoring {len(jobs_24h)} jobs for daily report (cached scores reused)...')
    scored = score_jobs_parallel(jobs_24h)
    _save_score_cache()

    today = datetime.now(timezone.utc).strftime('%b %d, %Y')
    html = build_email(
        f'Daily Report: {len(scored)} jobs in the last 24 hours',
        f'{today} | {scored_by(scored)} | Grouped by source, sorted by match',
        scored,
    )
    send_email(f'Daily job report | {len(scored)} jobs | {today}', html)
    print(f'Daily report sent: {len(scored)} jobs')

def backfill_scores(all_jobs):
    """AI-score up to BACKFILL_LIMIT listed jobs that have no AI score yet (rule-scored while AI was down)."""
    if not llm_score.available():
        return
    todo, urls = [], set()
    for j in all_jobs:
        url = j.get('job_url') or j.get('url')
        if url and url not in _score_notes and url not in urls:
            urls.add(url)
            todo.append(j)
    if not todo:
        return
    print(f'Backfilling AI scores: {min(len(todo), BACKFILL_LIMIT)} of {len(todo)} jobs without one...')
    llm_score.stop_after(BACKFILL_SECONDS)   # keep the hourly run short; the rest waits for the next run
    score_jobs_parallel(todo[:BACKFILL_LIMIT])
    _save_score_cache()

def daily_if_due(all_jobs, seen):
    """Send the daily report once per Amsterdam day at DAILY_AT (or the first run after it)."""
    import time
    from zoneinfo import ZoneInfo
    now = datetime.now(ZoneInfo('Europe/Amsterdam'))
    today = now.date().isoformat()
    if _load_json(DAILY_FILE).get('last') == today:
        print(f'Daily report already sent today ({today})')
        return
    target = now.replace(hour=DAILY_AT[0], minute=DAILY_AT[1], second=0, microsecond=0)
    if now < target - timedelta(minutes=45):
        print(f'Daily report not due yet (due {target:%H:%M} Amsterdam, now {now:%H:%M})')
        return
    if now < target:
        wait = (target - now).total_seconds()
        print(f'Waiting {wait / 60:.0f} min to send the daily report at {target:%H:%M} Amsterdam')
        time.sleep(wait)
    run_daily(all_jobs, seen)
    with open(DAILY_FILE, 'w') as f:
        json.dump({'last': today, 'sent_at': datetime.now(timezone.utc).isoformat()}, f)

# ── Main ───────────────────────────────────────────────────────────────────────

def main():
    daily_mode = '--daily' in sys.argv or '--daily-if-due' in sys.argv
    _load_score_cache()
    llm_score.stop_after(300)   # AI-score for at most 5 min; anything left gets a rule score now, AI next run
    all_jobs = load_all_jobs()
    if not all_jobs:
        print('No jobs found')
        return

    seen = load_seen()

    if '--daily-if-due' in sys.argv:
        daily_if_due(all_jobs, seen)
    elif daily_mode:
        run_daily(all_jobs, seen)
    else:
        seen = run_hourly(all_jobs, seen)
        save_seen(seen)
        backfill_scores(all_jobs)

if __name__ == '__main__':
    main()
