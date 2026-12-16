"""
LLM provider chain for job scoring, built on free tiers.

Order: Claude (only if ANTHROPIC_API_KEY is set and working) -> Gemini 3.5 Flash
-> Gemini 3.1 Flash-Lite -> Groq gpt-oss-120b. A provider that rate-limits (429/503)
or times out is skipped for a cool-down; one whose key is rejected, out of credit or out
of daily quota is switched off for the rest of the run. Plain HTTP, no SDKs.

    ask_json(system, user) -> (dict, provider_label) or (None, None) if every provider failed
"""
import json, os, threading, time
import requests

TIMEOUT = 45


class _Off(Exception):
    """Provider unusable for the rest of this run."""


class _Busy(Exception):
    """Provider temporarily unavailable; try the next one."""


def _check(r, name):
    if r.status_code == 200:
        return
    body = r.text[:300]
    low = body.lower()
    if r.status_code in (401, 403) or 'credit balance' in low or 'api key not valid' in low:
        raise _Off(f'{name}: {r.status_code} {body[:120]}')
    if r.status_code == 429 and any(k in low for k in ('per day', 'perday', 'daily', 'rpd', 'per_day')):
        raise _Off(f'{name}: daily quota used up')
    if r.status_code in (429, 500, 502, 503, 504, 529):
        raise _Busy(f'{name}: {r.status_code}')
    raise _Busy(f'{name}: {r.status_code} {body[:120]}')


def _claude(key, system, user):
    r = requests.post(
        'https://api.anthropic.com/v1/messages',
        headers={'x-api-key': key, 'anthropic-version': '2023-06-01', 'content-type': 'application/json'},
        json={'model': 'claude-sonnet-4-6', 'max_tokens': 400,
              'system': [{'type': 'text', 'text': system, 'cache_control': {'type': 'ephemeral'}}],
              'messages': [{'role': 'user', 'content': user}]},
        timeout=TIMEOUT)
    _check(r, 'claude')
    return r.json()['content'][0]['text']


def _gemini(model):
    def call(key, system, user):
        r = requests.post(
            f'https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent',
            headers={'x-goog-api-key': key},
            json={'systemInstruction': {'parts': [{'text': system}]},
                  'contents': [{'role': 'user', 'parts': [{'text': user}]}],
                  'generationConfig': {'responseMimeType': 'application/json',
                                       'thinkingConfig': {'thinkingLevel': 'low'}}},
            timeout=TIMEOUT)
        _check(r, model)
        parts = r.json()['candidates'][0]['content']['parts']
        return ''.join(p.get('text', '') for p in parts if not p.get('thought'))
    return call


def _groq(key, system, user):
    r = requests.post(
        'https://api.groq.com/openai/v1/chat/completions',
        headers={'Authorization': f'Bearer {key}'},
        json={'model': 'openai/gpt-oss-120b', 'reasoning_effort': 'low',
              'max_completion_tokens': 800, 'response_format': {'type': 'json_object'},
              'messages': [{'role': 'system', 'content': system}, {'role': 'user', 'content': user}]},
        timeout=TIMEOUT)
    _check(r, 'groq')
    return r.json()['choices'][0]['message']['content']


# (label, env var, call, min seconds between calls). Intervals keep each free tier
# under its per-minute limit: Gemini Flash ~10 RPM, Flash-Lite ~15 RPM, Groq 8K tokens/min.
_PROVIDERS = [
    ('claude-sonnet-4-6',     'ANTHROPIC_API_KEY', _claude,                            0),
    ('gemini-3.5-flash',      'GEMINI_API_KEY',    _gemini('gemini-3.5-flash'),       6.5),
    ('gemini-3.1-flash-lite', 'GEMINI_API_KEY',    _gemini('gemini-3.1-flash-lite'),  4.5),
    ('groq gpt-oss-120b',     'GROQ_API_KEY',      _groq,                             10),
]

_lock = threading.Lock()
_off: set = set()
_next_ok: dict = {}       # label -> earliest time the provider may be called again
RATE_LIMIT_WAIT = 20      # after a 429
OVERLOAD_WAIT = 300       # after a 503/5xx: capacity problems last minutes, not seconds
MAX_WAIT = 30             # per job: give up (rule score, retried next run) after this long
STRIKES_OFF = 3           # consecutive 429s that mean the quota is gone for today
_strikes: dict = {}
_stop_at = None           # wall-clock budget; after it every call returns (None, None)


def stop_after(seconds):
    """Stop calling providers after this many seconds (used to bound the backfill)."""
    global _stop_at
    _stop_at = time.time() + seconds


def available() -> bool:
    """True while at least one provider has a key and is not switched off."""
    with _lock:
        return any(os.environ.get(env) and label not in _off for label, env, _, _ in _PROVIDERS)


def _parse(text):
    text = (text or '').strip()
    return json.loads(text[text.index('{'):text.rindex('}') + 1])


def _claim():
    """Reserve the first usable provider in priority order, or return seconds to wait (None = none left)."""
    now = time.time()
    with _lock:
        soonest = None
        for label, env, call, gap in _PROVIDERS:
            key = os.environ.get(env, '')
            if not key or label in _off:
                continue
            t = _next_ok.get(label, 0)
            if t <= now:
                _next_ok[label] = now + gap
                return label, key, call
            soonest = t if soonest is None else min(soonest, t)
        return None if soonest is None else soonest - now


def ask_json(system, user):
    deadline = time.time() + MAX_WAIT
    if _stop_at is not None:
        deadline = min(deadline, _stop_at)
    while time.time() < deadline:
        got = _claim()
        if got is None:
            return None, None                      # every provider is off
        if not isinstance(got, tuple):
            time.sleep(min(got, max(0, deadline - time.time())) + 0.05)
            continue
        label, key, call = got
        try:
            out = _parse(call(key, system, user)), label
            _strikes[label] = 0
            return out
        except _Off as e:
            with _lock:
                if label not in _off:
                    print(f'  ⚠ {e}: {label} off for this run')
                _off.add(label)
        except (_Busy, requests.RequestException) as e:
            wait = RATE_LIMIT_WAIT if '429' in str(e) else OVERLOAD_WAIT
            with _lock:
                if '429' in str(e):
                    _strikes[label] = _strikes.get(label, 0) + 1
                    if _strikes[label] >= STRIKES_OFF:
                        if label not in _off:
                            print(f'  ⚠ {label}: {STRIKES_OFF} rate limits in a row, quota likely used up: off for this run')
                        _off.add(label)
                        continue
                _next_ok[label] = max(_next_ok.get(label, 0), time.time() + wait)
            print(f'  ⚠ {str(e)[:120]}: pausing {label} {wait}s')
        except (ValueError, KeyError, IndexError) as e:
            print(f'  ⚠ {label} returned unparsable output ({e}): trying next provider')
    return None, None


def short(text, limit=80):
    """Trim to limit chars at a word boundary."""
    text = ' '.join(str(text or '').split())
    if len(text) <= limit:
        return text
    return text[:limit].rsplit(' ', 1)[0].rstrip(',;:.') + '…'
