"""Guide Watchdog: monitor EPG listings, guide coverage and M3U refresh health.

When a provider's XMLTV feed starts returning 403/404, Dispatcharr's guide quietly falls back to
placeholders and nothing alerts. This plugin checks every EPG source on a schedule and
after successful EPG refreshes. A short refresh-health poll alerts when a problem starts
and one when it clears:
  - a source is in error, or has not refreshed for too long
  - a source's newest programme ends within the horizon (guide about to run out)
  - visible channels are assigned to a disabled/erroring source
  - the share of visible channels with listings in the next hours drops sharply
  - an M3U account stays in error across checks or goes too long without a successful refresh
EPG Janitor's watchdog can refresh stale sources; this one tells you about it.
"""
import datetime
import fcntl
import json
import logging
import os
import re

from celery import shared_task

# --- notifier: begin ---
import base64
import hashlib
import json as _notify_json
import smtplib
import ssl
from email.message import EmailMessage
from urllib.error import HTTPError
from urllib.parse import parse_qs, quote, unquote, urlencode, urlsplit
from urllib.request import Request, urlopen


_NOTIFY_SERVICES = {
    'tgram': 'telegram', 'discord': 'discord', 'slack': 'slack',
    'ntfy': 'ntfy', 'ntfys': 'ntfy', 'gotify': 'gotify', 'gotifys': 'gotify',
    'pover': 'pushover', 'json': 'json', 'jsons': 'json', 'mailto': 'email',
}


def _notify_origin(authority, transport):
    authority = unquote(authority)
    if any(c in '/?#@' or c.isspace() or ord(c) < 32 for c in authority):
        raise ValueError
    origin = urlsplit(f'{transport}://{authority}')
    if not origin.hostname or origin.port == 0:
        raise ValueError
    return origin._replace(netloc=origin.netloc.lower())


def _notify_path(path):
    return '/'.join(quote(unquote(part), safe='') for part in path.split('/'))


def _notify_addresses(scheme, value):
    service = _NOTIFY_SERVICES[scheme]
    if service in ('telegram', 'discord', 'slack'):
        parts = tuple(unquote(part) for part in value.split('/'))
        if not all(parts):
            raise ValueError
        if service == 'telegram' and len(parts) >= 2:
            token, *chats = parts
            chats = tuple(dict.fromkeys(chats))
            return (token, *sorted(chats)), [(token, chat) for chat in chats]
        if (service == 'discord' and len(parts) == 2) or (service == 'slack' and len(parts) == 3):
            return parts, [parts]
        raise ValueError
    if service == 'pushover':
        user, sep, token = value.partition('@')
        if not (user and sep and token) or '/' in value or '@' in token:
            raise ValueError
        parts = unquote(user), unquote(token)
    elif service == 'email':
        server, sep, options = value.partition('?')
        auth, at, authority = server.rpartition('@')
        user, colon, password = auth.partition(':')
        query = parse_qs(options, keep_blank_values=True)
        security, = query.get('security', ['starttls'])
        recipients, = query.get('to', [''])
        recipients = tuple(address.strip() for address in recipients.split(','))
        if (not sep or (at and not (user and colon))
                or security not in ('starttls', 'ssl', 'none')
                or not all('@' in address and '\n' not in address and '\r' not in address for address in recipients)):
            raise ValueError
        origin = _notify_origin(authority, 'smtp')
        port = origin.port or {'starttls': 587, 'ssl': 465, 'none': 25}[security]
        parts = origin.hostname, port, unquote(user), unquote(password), recipients, security
    else:
        transport = 'https' if scheme.endswith('s') else 'http'
        authority, slash, path = value.partition('/')
        if scheme == 'ntfy' and not slash and authority:
            transport, authority, slash, path = 'https', 'ntfy.sh', '/', authority
        if not slash or (not path and service != 'json'):
            raise ValueError
        auth, at, host = authority.rpartition('@')
        if at and service != 'ntfy':
            raise ValueError
        origin = _notify_origin(host, transport).geturl()
        if service == 'ntfy':
            user, colon, password = auth.partition(':')
            if '/' in path or (at and not (user and colon)):
                raise ValueError
            parts = origin + '/' + _notify_path(path), unquote(user), unquote(password)
        elif service == 'gotify':
            if '/' in path:
                raise ValueError
            parts = origin + '/message', unquote(path)
        else:
            # Keep the webhook path and query semantics, including escaped delimiters.
            parts = (origin + '/' + quote(path, safe="/%:@!$&'()*+,;=?[]"),)
    return parts, [parts]


def parse_urls(urls_text):
    targets, errors = [], []
    if not isinstance(urls_text, str):
        return targets, ['target 1: invalid target'] if urls_text is not None else errors
    for ordinal, url in enumerate(urls_text.split(), 1):
        scheme, sep, value = url.partition('://')
        scheme = scheme.lower()
        service = _NOTIFY_SERVICES.get(scheme) if sep else None
        if service is None:
            errors.append(f'target {ordinal}: unsupported scheme')
            continue
        label = f'target {ordinal} ({service})'
        try:
            normalized, destinations = _notify_addresses(scheme, value)
        except ValueError:
            errors.append(f'{label}: invalid target')
            continue
        fingerprint = hashlib.sha256(_notify_json.dumps([service, normalized]).encode()).hexdigest()
        for destination in destinations:
            key = fingerprint
            if service == 'telegram':
                key = hashlib.sha256(f'{fingerprint}:{destination[1]}'.encode()).hexdigest()
            targets.append((key, service, label, destination))
    return targets, errors


def _notify_post(url, body, timeout, headers=None):
    if headers is None:
        headers = {'Content-Type': 'application/json'}
        body = _notify_json.dumps(body).encode()
    if not any(name.lower() == 'user-agent' for name in headers):
        request_headers = {**headers, 'User-Agent': 'Dispatcharr-GuideWatchdog/1.3.0'}
    else:
        request_headers = headers
    request = Request(url, data=body, method='POST')
    # Keep authentication headers on the original request if the endpoint redirects.
    for name, value in request_headers.items():
        request.add_unredirected_header(name, value)
    with urlopen(request, timeout=timeout, context=ssl.create_default_context()):
        pass


def _notify_email(address, subject, text, timeout):
    host, port, user, password, recipients, security = address
    msg = EmailMessage()
    msg['From'] = user or 'dispatcharr@localhost'
    msg['To'] = ', '.join(recipients)
    msg['Subject'] = subject
    msg.set_content(text)
    if security == 'ssl':
        connection = smtplib.SMTP_SSL(host, port, timeout=timeout, context=ssl.create_default_context())
    else:
        connection = smtplib.SMTP(host, port, timeout=timeout)
    with connection as smtp:
        if security == 'starttls':
            smtp.starttls(context=ssl.create_default_context())
        if user:
            smtp.login(user, password)
        try:
            refused = smtp.send_message(msg)
        except smtplib.SMTPRecipientsRefused as error:
            refused = error.recipients
        if refused:
            code, _ = next(iter(refused.values()))
            raise smtplib.SMTPResponseException(code, b'')


def _notify_send(target, subject, text, timeout):
    _, service, _, address = target
    message = f'{subject}\n{text}' if subject else text
    if service == 'telegram':
        token, chat = address
        url = f'https://api.telegram.org/bot{quote(token, safe=":")}/sendMessage'
        for start in range(0, max(1, len(message)), 3900):
            _notify_post(url, {'chat_id': chat, 'text': message[start:start + 3900]}, timeout)
    elif service == 'discord':
        url = 'https://discord.com/api/webhooks/' + '/'.join(quote(part, safe='') for part in address)
        for start in range(0, max(1, len(message)), 1900):
            _notify_post(url, {'content': message[start:start + 1900]}, timeout)
    elif service == 'slack':
        url = 'https://hooks.slack.com/services/' + '/'.join(quote(part, safe='') for part in address)
        _notify_post(url, {'text': message}, timeout)
    elif service == 'ntfy':
        url, user, password = address
        headers = {'Content-Type': 'text/plain; charset=utf-8', 'Title': ' '.join(subject.splitlines()).encode()}
        if user:
            headers['Authorization'] = b'Basic ' + base64.b64encode(f'{user}:{password}'.encode())
        _notify_post(url, text.encode(), timeout, headers)
    elif service == 'gotify':
        url, token = address
        headers = {'Content-Type': 'application/json', 'X-Gotify-Key': token}
        _notify_post(url, _notify_json.dumps({'title': subject, 'message': text}).encode(), timeout, headers)
    elif service == 'pushover':
        user, token = address
        body = urlencode({'user': user, 'token': token, 'title': subject, 'message': text}).encode()
        _notify_post('https://api.pushover.net/1/messages.json', body, timeout,
                     {'Content-Type': 'application/x-www-form-urlencoded'})
    elif service == 'json':
        _notify_post(address[0], {'title': subject, 'body': text, 'type': 'info'}, timeout)
    elif service == 'email':
        _notify_email(address, subject, text, timeout)


def _notify_target(target, subject, text, timeout=20):
    try:
        _notify_send(target, subject, text, timeout)
        return None
    except HTTPError as error:
        reason = f'HTTP {error.code}' if isinstance(error.code, int) and 100 <= error.code <= 599 else 'connection failed'
    except smtplib.SMTPResponseException as error:
        code = error.smtp_code
        reason = f'SMTP error {code}' if isinstance(code, int) and 100 <= code <= 599 else 'connection failed'
    except Exception as error:
        # urllib wraps some transport errors in URLError. Inspect the type only.
        cause = getattr(error, 'reason', error)
        if isinstance(cause, TimeoutError):
            reason = 'timed out'
        elif isinstance(cause, ssl.SSLError):
            reason = 'TLS error'
        else:
            reason = 'connection failed'
    return f'{target[2]}: {reason}'


def notify(urls_text, subject, text, timeout=20):
    targets, errors = parse_urls(urls_text)
    for target in targets:
        error = _notify_target(target, subject, text, timeout)
        if error:
            errors.append(error)
    return errors
# --- notifier: end ---

PLUGIN_KEY = "guide_watchdog"
TASK_NAME = "guide_watchdog.scheduled_check"
REFRESH_TASK_NAME = "guide_watchdog.scheduled_refresh_check"
REFRESH_CHECK_SECONDS = 30
LOGGER = logging.getLogger("plugins.guide_watchdog")
# 2 = coverage over channels on a real (non-dummy, non-ignored) source; 1.0.0 divided by all visible channels.
COVERAGE_BASIS = 2

NOTIFY_FIELDS = [
    {"id": "info_notify", "type": "info", "label": "Alerts",
     "description": "Configure notification URLs and/or the Telegram and email fields below."},
    {"id": "notify_urls", "label": "Notification URLs", "type": "string", "input_type": "password", "default": "",
     "help_text": "Separate URLs with spaces: tgram://, discord://, slack://, ntfy(s)://, gotify(s)://, pover://, json(s)://, mailto://."},
    {"id": "server_label", "label": "Server label", "type": "string", "default": "",
     "help_text": "Name used in alerts, e.g. Living room. Empty = hostname."},
    {"id": "telegram_bot_token", "label": "Telegram bot token", "type": "string", "input_type": "password", "default": ""},
    {"id": "telegram_chat_id", "label": "Telegram chat id", "type": "string", "default": ""},
    {"id": "notify_email", "label": "Email to (comma-separated)", "type": "string", "default": ""},
    {"id": "smtp_host", "label": "SMTP host", "type": "string", "default": ""},
    {"id": "smtp_port", "label": "SMTP port", "type": "number", "default": 587},
    {"id": "smtp_security", "label": "SMTP security", "type": "select", "default": "starttls",
     "options": [{"value": "starttls", "label": "STARTTLS"}, {"value": "ssl", "label": "SSL/TLS"}, {"value": "none", "label": "None"}]},
    {"id": "smtp_username", "label": "SMTP username", "type": "string", "default": ""},
    {"id": "smtp_password", "label": "SMTP password", "type": "string", "input_type": "password", "default": ""},
]

FIELDS = [
    {"id": "check_interval_hours", "label": "Check every (hours)", "type": "number", "default": 3},
    {"id": "stale_hours", "label": "Source stale after (hours without a successful refresh)", "type": "number", "default": 36},
    {"id": "horizon_hours", "label": "Warn when a source's listings end within (hours)", "type": "number", "default": 12},
    {"id": "coverage_hours", "label": "Coverage window (hours ahead)", "type": "number", "default": 24,
     "help_text": "A channel counts as covered if it has any listing in this window. Short windows dip every day where a provider's file ends."},
    {"id": "coverage_drop_points", "label": "Alert when coverage drops by (percentage points)", "type": "number", "default": 15},
    {"id": "ignore_sources", "label": "Ignore sources (comma-separated names)", "type": "string", "default": "",
     "help_text": "Sources you have switched off on purpose and do not want reported."},
    {"id": "m3u_enabled", "label": "Watch M3U refreshes", "type": "boolean", "default": True},
    {"id": "m3u_error_minutes", "label": "Alert after M3U error (minutes)", "type": "number", "default": 10,
     "help_text": "Minutes since the first check saw the error. Minimum 1. Retries in progress keep the timer running."},
    {"id": "m3u_stale_hours", "label": "M3U stale after (hours)", "type": "number", "default": 0,
     "help_text": "0 = twice each account's refresh interval. Accounts with interval 0 skip the automatic stale check."},
    {"id": "ignore_m3u_accounts", "label": "Ignore M3U accounts (comma-separated names)", "type": "string", "default": ""},
] + NOTIFY_FIELDS

ACTIONS = [
    {"id": "check_now", "label": "Check now", "description": "Check EPG sources, guide coverage and M3U refresh health now.",
     "button_label": "Check", "button_color": "blue"},
    {"id": "report", "label": "Report", "description": "EPG source status, guide coverage and M3U refresh health.", "button_label": "Show"},
    {"id": "apply_schedule", "label": "Apply schedule", "description": "Set up both schedules on a fresh install or apply a new guide check interval.",
     "button_label": "Apply"},
    {"id": "test_alert", "label": "Send test alert", "description": "Send a test message to all configured destinations.", "button_label": "Test"},
    {"id": "status", "label": "Status", "description": "Last check, open problems and schedule.", "button_label": "Status"},
    {"id": "on_epg_event", "label": "After EPG refresh (automatic)", "description": "Runs after a successful EPG refresh.",
     "events": ["epg_refresh"], "button_label": "Run"},
    {"id": "on_m3u_event", "label": "After M3U refresh (automatic)", "description": "Checks M3U refresh health after a successful playlist refresh.",
     "events": ["m3u_refresh"], "button_label": "Run"},
]


def _now():
    return datetime.datetime.now(datetime.timezone.utc)


def _data_dir():
    try:
        from apps.plugins.loader import PluginManager
        plugin = PluginManager.get().get_plugin(PLUGIN_KEY)
    except Exception:
        LOGGER.debug("Could not look up Dispatcharr plugin storage", exc_info=True)
    else:
        if plugin and plugin.data_dir:
            return plugin.data_dir

    # Before discovery, use the same parent directory and storage slug as the loader.
    from apps.plugins.models import PluginConfig
    cfg = PluginConfig.objects.filter(key=PLUGIN_KEY).first()
    slug = cfg.slug if cfg else None
    if not isinstance(slug, str) or slug in ("", ".", "..") or os.path.basename(slug) != slug:
        slug = PLUGIN_KEY
    plugins_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(plugins_dir, "_data", slug)


def _load_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def _save_json(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, separators=(",", ":"), default=str)
    os.replace(tmp, path)


def _settings_from_db():
    from apps.plugins.models import PluginConfig
    cfg = PluginConfig.objects.filter(key=PLUGIN_KEY).first()
    merged = {f["id"]: f.get("default") for f in FIELDS if f.get("type") != "info"}
    if cfg and cfg.settings:
        merged.update(cfg.settings)
    return merged, bool(cfg and cfg.enabled)


def _label(settings):
    return settings.get("server_label") or os.uname().nodename


def _notify_urls(settings):
    urls = [settings.get("notify_urls") or ""]
    token = (settings.get("telegram_bot_token") or "").strip()
    chat = str(settings.get("telegram_chat_id") or "").strip()
    if token and chat:
        urls.append(f"tgram://{quote(token, safe=':')}/{quote(chat, safe='')}")

    recipients = [address.strip() for address in (settings.get("notify_email") or "").split(",") if address.strip()]
    host = (settings.get("smtp_host") or "").strip()
    if recipients and host:
        user = settings.get("smtp_username") or ""
        password = settings.get("smtp_password") or ""
        auth = f"{quote(user, safe='')}:{quote(password, safe='')}@" if user else ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        try:
            port = int(settings.get("smtp_port") or 587)
        except (TypeError, ValueError, OverflowError):
            port = "invalid"
        options = urlencode({"to": ",".join(recipients), "security": settings.get("smtp_security", "starttls")})
        urls.append(f"mailto://{auth}{quote(host, safe='[]:')}:{port}?{options}")
    return " ".join(urls).strip()


def _notify(settings, subject, text):
    errors = notify(_notify_urls(settings), subject, text)
    for error in errors:
        LOGGER.warning("%s", error)
    return errors


def _system_event(event_type, **details):
    try:
        from core.utils import log_system_event
        log_system_event(event_type, **details)
    except Exception:
        LOGGER.exception("could not log system event")


def _visible_channel_ids():
    """Channels enabled in at least one profile (what players actually show)."""
    from apps.channels.models import Channel, ChannelProfileMembership
    ids = set(ChannelProfileMembership.objects.filter(enabled=True).values_list("channel_id", flat=True))
    return ids or set(Channel.objects.values_list("id", flat=True))


REFRESH_REASONS = {
    "timeout": "timed out",
    "connection_refused": "connection refused",
    "connection_failed": "connection failed",
    "dns": "DNS lookup failed",
    "tls": "SSL error",
    "no_streams": "no streams returned",
    "auth": "authentication failed",
    "invalid_response": "invalid response",
    "expired": "account expired",
    "disabled": "account disabled",
    "unknown": "refresh error (see Dispatcharr)",
}

REFRESH_PATTERNS = {
    "timeout": r"timed out|time[ -]?out",
    "connection_refused": r"connection refused",
    "connection_failed": r"connection failed|failed to establish a new connection|connection reset",
    "dns": r"dns lookup failed|name resolution|name or service not known|getaddrinfo failed|failed to resolve",
    "tls": r"ssl[ _-]?error|tls[ _-]?error|certificate verify failed",
    "no_streams": r"no streams returned|no streams found",
    "auth": r"authentication failed|invalid credentials",
    "invalid_response": r"invalid response",
    "expired": r"account (?:has )?expired",
    "disabled": r"account (?:is )?disabled",
}


def _refresh_reason(message):
    message = message or ""
    http = re.search(r"\bHTTP(?: error)?[: ]+([1-5][0-9]{2})\b|\b([1-5][0-9]{2}) (?:Client|Server) Error\b",
                     message, re.IGNORECASE)
    if http:
        return int(http.group(1) or http.group(2))
    for code, pattern in REFRESH_PATTERNS.items():
        if re.search(pattern, message, re.IGNORECASE):
            return code
    return "unknown"


def _reason_text(reason):
    if isinstance(reason, int) and 100 <= reason <= 599:
        return f"HTTP {reason}"
    return REFRESH_REASONS.get(reason, REFRESH_REASONS["unknown"])


def _collect(settings):
    from django.db.models import Count, Max
    from apps.channels.models import Channel
    from apps.epg.models import EPGSource, ProgramData

    now = _now()
    ignore = {s.strip().lower() for s in (settings.get("ignore_sources") or "").split(",") if s.strip()}
    visible = _visible_channel_ids()
    assigned = dict(Channel.objects.filter(id__in=visible, epg_data__isnull=False)
                    .values_list("epg_data__epg_source_id").annotate(n=Count("id")))
    newest = dict(ProgramData.objects.values_list("epg__epg_source_id").annotate(m=Max("end_time")))

    sources = []
    for s in EPGSource.objects.all().order_by("name"):
        if s.source_type == "dummy":
            continue
        horizon = newest.get(s.id)
        sources.append({
            "id": s.id, "name": s.name, "type": s.source_type, "active": s.is_active, "status": s.status,
            "reason": _refresh_reason(s.last_message) if s.status == "error" else None,
            "updated": s.updated_at.isoformat() if s.updated_at else None,
            "newest_listing": horizon.isoformat() if horizon else None,
            "hours_left": round((horizon - now).total_seconds() / 3600, 1) if horizon else None,
            "visible_channels_assigned": assigned.get(s.id, 0), "ignored": s.name.lower() in ignore,
        })

    # Dummy sources have no programme rows (listings are generated at export), and unmapped channels have no guide
    # to lose, so coverage counts only channels on a real source.
    window_end = now + datetime.timedelta(hours=float(settings.get("coverage_hours") or 24))
    real = [s["id"] for s in sources if not s["ignored"]]
    with_epg = Channel.objects.filter(id__in=visible, epg_data__epg_source_id__in=real)
    n_epg = with_epg.count()
    covered = with_epg.filter(epg_data__programs__end_time__gt=now, epg_data__programs__start_time__lt=window_end).distinct().count()
    return {"checked": now.isoformat(), "sources": sources, "visible_channels": len(visible),
            "channels_with_epg": n_epg, "covered": covered,
            "coverage_pct": round(100.0 * covered / max(1, n_epg), 1)}


def _problems(snap, settings, prev_cov):
    stale_h, horizon_h = float(settings.get("stale_hours") or 36), float(settings.get("horizon_hours") or 12)
    now = datetime.datetime.fromisoformat(snap["checked"])
    probs = {}
    for s in snap["sources"]:
        if s["ignored"]:
            continue
        key = f"src{s['id']}"
        if not s["active"]:
            if s["visible_channels_assigned"]:
                probs[key] = f"{s['name']}: disabled but {s['visible_channels_assigned']} visible channels use it ({s['status']})"
            continue
        if s["status"] == "error":
            probs[key] = f"{s['name']}: {_reason_text(s.get('reason'))}"
        elif s["updated"] and (now - datetime.datetime.fromisoformat(s["updated"])).total_seconds() > stale_h * 3600:
            probs[key] = f"{s['name']}: no refresh for {round((now - datetime.datetime.fromisoformat(s['updated'])).total_seconds() / 3600)} h"
        elif s["hours_left"] is None and s["visible_channels_assigned"]:
            probs[key] = f"{s['name']}: no listings at all, {s['visible_channels_assigned']} visible channels assigned"
        elif s["hours_left"] is not None and s["hours_left"] < horizon_h and s["visible_channels_assigned"]:
            probs[key] = f"{s['name']}: listings run out in {s['hours_left']} h"
    drop = float(settings.get("coverage_drop_points") or 15)
    if prev_cov is not None and prev_cov - snap["coverage_pct"] >= drop:
        probs["coverage"] = f"Guide coverage fell from {prev_cov}% to {snap['coverage_pct']}% of channels on a real guide source"
    return probs


def _load_state(path, settings):
    state = _load_json(path, {})
    if state.get("safe_alert_text"):
        return state

    # A 1.2.2 problem value could contain an exception or provider response.
    # Keep its key for deduplication and reconstruct the explanation from the last snapshot.
    snap = state.get("last") or {}
    sources = snap.get("sources", [])
    for source in sources:
        message = source.pop("message", None)
        source["reason"] = _refresh_reason(message) if source["status"] == "error" else None
    rebuilt = _problems(snap, settings, state.get("coverage_baseline")) if "checked" in snap else {}
    fallback = {f"src{source['id']}": f"{source['name']}: previous EPG problem" for source in sources}
    fallback["coverage"] = "Previous guide coverage drop"
    state["problems"] = {
        key: rebuilt.get(key, fallback.get(key, "Previous EPG problem"))
        for key in state.get("problems", {})
    }
    state["safe_alert_text"] = True
    return state


def _epg_error_keys(sources, previous):
    return {key for key, status in sources if status == "error"
            or (key in previous and status in ("fetching", "parsing"))}


def _check_epg(settings, state, prev, trigger, refresh_only):
    previous_errors = set(state.get("epg_errors", []))
    if "epg_errors" not in state:
        previous_errors = {f"src{s['id']}" for s in (state.get("last") or {}).get("sources", [])
                           if s["active"] and not s["ignored"] and s["status"] == "error"}
    if refresh_only:
        from apps.epg.models import EPGSource

        ignored = {name.strip().lower() for name in (settings.get("ignore_sources") or "").split(",")}
        rows = EPGSource.objects.filter(is_active=True).exclude(source_type="dummy").values_list("id", "name", "status")
        errors = _epg_error_keys(((f"src{pk}", status) for pk, name, status in rows if name.lower() not in ignored),
                                 previous_errors)
        if errors == previous_errors:
            return {key: text for key, text in prev.items() if not key.startswith("m3u")}

    snap = _collect(settings)
    statuses = {f"src{s['id']}": s["status"] for s in snap["sources"] if s["active"] and not s["ignored"]}
    errors = _epg_error_keys(statuses.items(), previous_errors)
    state["epg_errors"] = sorted(errors)
    base_cov = state.get("coverage_baseline") if state.get("coverage_basis") == COVERAGE_BASIS else None
    probs = _problems(snap, settings, None if refresh_only else base_cov)
    for key in errors & prev.keys():
        # A retry in progress leaves the open error in place until it finishes.
        if statuses[key] != "error":
            probs[key] = prev[key]
    if refresh_only:
        result = {key: text for key, text in prev.items() if not key.startswith("m3u")}
        for key in previous_errors | errors:
            result.pop(key, None)
            if key in probs:
                result[key] = probs[key]
        return result

    if state.get("coverage_basis") != COVERAGE_BASIS:
        # Old numbers are on another scale: start the baseline over and drop the old coverage problem quietly.
        state.update({"coverage_basis": COVERAGE_BASIS, "coverage_baseline": None, "coverage_low": 0})
        prev.pop("coverage", None)
    # Coverage baseline only moves up slowly, so a gradual slide still trips the alert.
    # A coverage drop must show on two checks in a row before it alerts (one-off dips clear on the next refresh).
    state["coverage_low"] = state.get("coverage_low", 0) + 1 if "coverage" in probs else 0
    if "coverage" in probs and state["coverage_low"] < 2 and "coverage" not in prev:
        probs.pop("coverage")
        snap["coverage_pending"] = True
    if "coverage" not in probs and not snap.get("coverage_pending"):
        state["coverage_baseline"] = snap["coverage_pct"] if base_cov is None else max(snap["coverage_pct"], round(base_cov * 0.9 + snap["coverage_pct"] * 0.1, 1))
    state.update({"last": snap, "last_trigger": trigger})
    return probs


def _check_m3u(settings, state, prev, event_account):
    now = _now()
    accounts = []
    if settings.get("m3u_enabled", True):
        from apps.m3u.models import M3UAccount

        ignored = {name.strip().lower() for name in (settings.get("ignore_m3u_accounts") or "").split(",")}
        rows = M3UAccount.objects.filter(is_active=True, locked=False).only(
            "id", "name", "status", "last_message", "updated_at", "created_at", "refresh_interval",
        ).order_by("name")
        accounts = [account for account in rows
                    if account.name.lower() not in ignored]

    if event_account is not None and not any(account.name == event_account for account in accounts):
        return None

    error_minutes = settings.get("m3u_error_minutes")
    threshold = 10 if error_minutes in (None, "") else max(1, float(error_minutes))
    stale_hours = float(settings.get("m3u_stale_hours") or 0)
    previous = state.get("m3u", {})
    observations, probs = {}, {}
    for account in accounts:
        key = f"m3u{account.id}"
        old = previous.get(key, {})
        updated = account.updated_at.isoformat() if account.updated_at else None
        since = account.updated_at or account.created_at
        error_since, reason = None, None
        if account.status in ("error", "fetching", "parsing") and old.get("updated") == updated:
            error_since = old.get("error_since", old.get("error_checked"))
            reason = old.get("reason")
        if account.status == "error":
            error_since = error_since or now.isoformat()
            reason = _refresh_reason(account.last_message)

        observations[key] = {
            "name": account.name, "status": account.status, "error_since": error_since,
            "reason": reason, "updated": updated,
        }
        issues = []
        if error_since:
            minutes = (now - datetime.datetime.fromisoformat(error_since)).total_seconds() / 60
            if minutes >= threshold:
                issues.append(f"{account.name}: refresh failing for {int(minutes)} min ({_reason_text(reason)})")
        limit = stale_hours or 2 * account.refresh_interval
        hours_since_success = (now - since).total_seconds() / 3600
        if limit > 0 and hours_since_success > limit:
            issues.append(f"{account.name}: no successful refresh for {round(hours_since_success)} h")
        if issues:
            probs[key] = ". ".join(issues)

    for key in previous.keys() - observations.keys():
        prev.pop(key, None)
    state["m3u"] = observations
    return probs


def _coverage_text(snap, settings):
    if not snap:
        return "Guide coverage has not been checked yet."
    return (f"Coverage: {snap['covered']}/{snap['channels_with_epg']} channels on a real guide source have listings "
            f"in the next {settings.get('coverage_hours') or 24} h ({snap['coverage_pct']}%).")


def _do_check(settings, trigger, event_account=None, refresh_only=False, data_dir=None):
    try:
        _ensure_schedule()
    except Exception:
        # Best effort: a scheduler DB error must not stop the health check itself.
        LOGGER.exception("could not create the refresh health schedule")
    data_dir = data_dir or _data_dir()
    os.makedirs(data_dir, exist_ok=True)
    state_path = os.path.join(data_dir, "state.json")
    with open(os.path.join(data_dir, ".state.lock"), "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = _load_state(state_path, settings)
        prev = state["problems"]
        m3u_probs = _check_m3u(settings, state, prev, event_account)
        if m3u_probs is None:
            return {"status": "ok", "message": "M3U event ignored."}
        if event_account is not None:
            probs = {key: text for key, text in prev.items() if not key.startswith("m3u")}
        else:
            probs = _check_epg(settings, state, prev, trigger, refresh_only)
        probs.update(m3u_probs)

        new = {key: text for key, text in probs.items() if key not in prev}
        cleared = {key: text for key, text in prev.items() if key not in probs}
        coverage = _coverage_text(state.get("last"), settings)
        if new or cleared:
            lines = [f"🔴 {v}" for v in new.values()] + [f"🟢 cleared: {v}" for v in cleared.values()]
            still = [v for k, v in probs.items() if k not in new]
            if still:
                lines.append("\nStill open:\n" + "\n".join(f"• {v}" for v in still))
            lines.append("\n" + coverage)
            icon = "⚠️" if new else "✅"
            subject = f"{icon} Guide Watchdog ({_label(settings)}): {len(probs)} open problem(s)"
        state["problems"] = probs
        _save_json(state_path, state)

    if new or cleared:
        errs = _notify(settings, subject, "\n".join(lines))
        _system_event("guide_watchdog_alert", new=len(new), cleared=len(cleared), open=len(probs), trigger=trigger, delivery_errors=errs)

    msg = "\n".join(f"• {v}" for v in probs.values()) or "No problems."
    return {"status": "warning" if probs else "ok", "message": f"{msg}\n\n{coverage}"}


def _m3u_status(state):
    rows = []
    for account in state.get("m3u", {}).values():
        status = account["status"]
        error_since = account.get("error_since", account.get("error_checked"))
        if error_since:
            status += f", refresh failing since {error_since[:16]} UTC"
        updated = str(account["updated"])[:16] if account["updated"] else "never"
        rows.append(f"• {account['name']}: {status}, last successful refresh {updated}")
    return "\nM3U refresh health:\n" + "\n".join(rows) if rows else ""


def _report(settings, data_dir=None):
    st = _load_state(os.path.join(data_dir or _data_dir(), "state.json"), settings)
    snap = st.get("last")
    m3u = _m3u_status(st)
    problems = "\n".join(f"• {text}" for text in st["problems"].values())
    open_problems = "\n\nOpen problems:\n" + problems if problems else ""
    if not snap:
        return {"status": "ok", "message": "No EPG check has run yet." + m3u + open_problems}
    rows = []
    for s in snap["sources"]:
        left = f"{s['hours_left']} h left" if s["hours_left"] is not None else "no listings"
        rows.append(f"• {s['name']} [{'on' if s['active'] else 'off'}{', ignored' if s['ignored'] else ''}] {s['status']}, {left}, "
                    f"{s['visible_channels_assigned']} visible ch, refreshed {str(s['updated'])[:16]}")
    return {"status": "ok", "message": f"Checked {snap['checked'][:16]} UTC ({st.get('last_trigger')})\n" + "\n".join(rows) +
            f"\n\nCoverage {snap['coverage_pct']}% ({snap['covered']}/{snap.get('channels_with_epg')}); baseline {st.get('coverage_baseline')}%" +
            m3u + open_problems, "snapshot": snap}


def _ensure_schedule(settings=None):
    from django_celery_beat.models import IntervalSchedule, PeriodicTask

    name = "Guide Watchdog refresh health"
    if settings is None and PeriodicTask.objects.filter(name=name).exists():
        return

    from apps.plugins.models import PluginConfig
    from django.db import transaction

    # Dispatcharr takes this same row lock when disabling the plugin.
    # Serialize schedule writers and recheck after taking the lock.
    with transaction.atomic():
        cfg = PluginConfig.objects.select_for_update().filter(key=PLUGIN_KEY).first()
        if not cfg or not cfg.enabled:
            return
        if settings is None and PeriodicTask.objects.filter(name=name).exists():
            return
        refresh, _ = IntervalSchedule.objects.get_or_create(every=REFRESH_CHECK_SECONDS, period=IntervalSchedule.SECONDS)
        # The thread-pool DVR worker handles plugin tasks (upstream #1460).
        defaults = {"task": REFRESH_TASK_NAME, "interval": refresh, "crontab": None, "enabled": True,
                    "queue": "dvr", "expire_seconds": REFRESH_CHECK_SECONDS}
        if settings is None:
            PeriodicTask.objects.get_or_create(name=name, defaults=defaults)
            return
        PeriodicTask.objects.update_or_create(name=name, defaults=defaults)
        hours = max(1, int(float(settings.get("check_interval_hours") or 3)))
        every, _ = IntervalSchedule.objects.get_or_create(every=hours, period=IntervalSchedule.HOURS)
        PeriodicTask.objects.update_or_create(
            name="Guide Watchdog check",
            defaults={"task": TASK_NAME, "interval": every, "crontab": None, "enabled": True, "queue": "dvr"},
        )
        return f"Guide checks every {hours} h. Refresh health checks every {REFRESH_CHECK_SECONDS} s."


@shared_task(name=TASK_NAME)
def scheduled_check():
    settings, enabled = _settings_from_db()
    if not enabled:
        return "disabled"
    return _do_check(settings, "schedule")["message"]


@shared_task(name=REFRESH_TASK_NAME, ignore_result=True)
def scheduled_refresh_check():
    settings, enabled = _settings_from_db()
    if enabled:
        _do_check(settings, "refresh health schedule", refresh_only=True)


class Plugin:
    name = "Guide Watchdog"
    version = "1.3.0"
    description = ("EPG and M3U refresh monitoring with alerts for failures, stale data, expiring listings and "
                   "drops in guide coverage.")
    author = "funkasaur"
    license = "MIT"
    help_url = "https://github.com/funkasaur/dispatcharr-guide-watchdog"
    repo_url = "https://github.com/funkasaur/dispatcharr-guide-watchdog"
    manifest_version = 2
    min_dispatcharr_version = "v0.34.0"
    # background_tasks: guide and refresh health schedules; outbound_network: optional alerts.
    capabilities = ["background_tasks", "outbound_network"]
    fields = FIELDS
    actions = ACTIONS

    def run(self, action, params, context):
        data_dir = context.get("data_dir")
        settings = context.get("settings", {})
        if action == "check_now":
            return _do_check(settings, "manual", data_dir=data_dir)
        if action == "on_epg_event":
            payload = params.get("payload") or params
            return _do_check(settings, f"epg event {payload.get('source_name', '')}".strip(), data_dir=data_dir)
        if action == "on_m3u_event":
            event = params.get("event")
            payload = params.get("payload") or {}
            if event != "m3u_refresh" or not payload.get("account_name"):
                return {"status": "ok", "message": "M3U event ignored."}
            return _do_check(settings, event, event_account=payload["account_name"], data_dir=data_dir)
        if action == "report":
            return _report(settings, data_dir)
        if action == "apply_schedule":
            message = _ensure_schedule(settings)
            return {"status": "ok", "message": message} if message else {"status": "error", "message": "Plugin is disabled."}
        if action == "status":
            st = _load_state(os.path.join(data_dir or _data_dir(), "state.json"), settings)
            try:
                from django_celery_beat.models import PeriodicTask
                def schedule_status(task_name):
                    pt = PeriodicTask.objects.filter(task=task_name).first()
                    return f"{pt.interval} enabled={pt.enabled} last_run={pt.last_run_at}" if pt else "not scheduled"

                sched = f"Guide: {schedule_status(TASK_NAME)}\nRefresh health: {schedule_status(REFRESH_TASK_NAME)}"
            except Exception:
                sched = "unknown"
            snap = st.get("last") or {}
            probs = "\n".join(f"• {v}" for v in st.get("problems", {}).values()) or "none"
            return {"status": "ok", "message": f"Last check: {str(snap.get('checked'))[:16]} UTC ({st.get('last_trigger')})\n"
                                               f"Coverage {snap.get('coverage_pct')}% ({snap.get('covered')}/{snap.get('channels_with_epg')} on real sources), "
                                               f"baseline {st.get('coverage_baseline')}%, low checks {st.get('coverage_low', 0)}\n"
                                               f"Open: {probs}\nSchedules\n{sched}" + _m3u_status(st)}
        if action == "test_alert":
            if not _notify_urls(settings):
                return {"status": "error", "message": "No notification destinations configured."}
            errs = _notify(settings, f"✅ Guide Watchdog ({_label(settings)}) test", "Test alert from the Guide Watchdog plugin.")
            return {"status": "error" if errs else "ok", "message": "\n".join(errs) or "Sent."}
        return {"status": "error", "message": f"Unknown action {action}"}
