# _*_ coding: utf-8 -*-
"""Bridge Prowlarr indexers into MoviePilot v3 站点管理.

The bridged sites use the same shape as the v3 JackettBridge plugin: a
non-resolvable ``prowlarr-<id>.extend`` virtual domain, a Torznab/Newznab RSS
address backed by Prowlarr's per-indexer ``/newznab`` endpoint, and a matching
virtual indexer registered through the host's ``SitesHelper``.  The host's
spider skips virtual domains (``search`` is empty on the indexer config), so
actual results are served by this plugin's resource-source channel.

Site rows are written with ``app.db.oper.site.SiteOper`` (a ``DbOper`` owning
its own transaction).  This module keeps all planning pure and host-free so it
can be tested without a MoviePilot installation.
"""
from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple
from urllib.parse import quote_plus, urlencode, urlsplit

DEFAULT_SITE_PRIORITY = 0
DEFAULT_SITE_TIMEOUT = 5
DEFAULT_NAME_PREFIX = "ProwlarrExtend-"
DEFAULT_RESULT_NUM = 100
DEFAULT_CATEGORIES: Tuple[int, ...] = (2000, 3000, 5000)
VIRTUAL_DOMAIN_PREFIX = "prowlarr-"
VIRTUAL_DOMAIN_SUFFIX = "extend"
_MISSING = object()

_VIRTUAL_DOMAIN_RE = re.compile(r"^prowlarr-(\d+)\.extend$")
_LEGACY_DOMAIN_RE = re.compile(r"^\d+\.prowlarr\.extend$")
_BASE_URL_FIELD_NAMES = {
    "baseurl", "base_url", "siteurl", "site_url", "url", "apiurl", "api_url",
}
_PRIVATE_HOST_RE = re.compile(
    r"^(?:localhost|127\.\d+\.\d+\.\d+|10\.\d+\.\d+\.\d+|"
    r"192\.168\.\d+\.\d+|172\.(?:1[6-9]|2\d|3[01])\.\d+\.\d+|"
    r"169\.254\.\d+\.\d+)$"
)


def normalize_domain(value: Any) -> str:
    """Return a host-only domain key, tolerating URL-shaped legacy values."""
    text = str(value or "").strip().lower()
    if not text:
        return ""
    if "://" in text:
        parsed = urlsplit(text)
        text = parsed.hostname or ""
    else:
        text = text.strip("/").split("/", 1)[0].split("?", 1)[0]
        text = text.rsplit(":", 1)[0] if text.count(":") == 1 else text
    text = text.strip(".").lower()
    if text.startswith("www."):
        text = text[4:]
    return text


def virtual_domain(indexer_id: str) -> str:
    """Stable virtual domain, mirroring JackettBridge's ``jackett-*.extend``."""
    return f"{VIRTUAL_DOMAIN_PREFIX}{indexer_id}.{VIRTUAL_DOMAIN_SUFFIX}"


def virtual_site_url(indexer_id: str) -> str:
    return f"https://{virtual_domain(indexer_id)}/"


def is_virtual_domain(domain: Any) -> bool:
    return bool(_VIRTUAL_DOMAIN_RE.match(normalize_domain(domain)))


def is_legacy_virtual_domain(domain: Any) -> bool:
    return bool(_LEGACY_DOMAIN_RE.match(normalize_domain(domain)))


def newznab_endpoint(indexer_id: str, host: str) -> str:
    """Prowlarr's Torznab-compatible entry for one indexer."""
    return f"{str(host or '').strip().rstrip('/')}/api/v1/indexer/{indexer_id}/newznab"


def torznab_rss_url(
    indexer_id: str,
    host: str,
    api_key: str,
    *,
    categories: Iterable[Any] = DEFAULT_CATEGORIES,
    limit: int = DEFAULT_RESULT_NUM,
) -> str:
    """RSS address shown in 站点管理 and consumed by rss-mode refresh."""
    params = [
        ("apikey", str(api_key or "")),
        ("t", "search"),
        ("q", ""),
        ("cat", ",".join(str(item) for item in categories)),
        ("limit", str(limit)),
    ]
    return f"{newznab_endpoint(indexer_id, host)}?{urlencode(params, quote_via=quote_plus)}"


def _public_like_host(host: str) -> bool:
    host = host.strip(".").lower()
    if not host or "." not in host or _PRIVATE_HOST_RE.match(host):
        return False
    if host.endswith((".local", ".internal", ".lan", ".localhost", ".invalid", ".extend")):
        return False
    return True


def extract_base_url(indexer: Mapping[str, Any]) -> str:
    """Read the tracker's own URL from a Prowlarr /api/v1/indexer entry.

    Only used as informational metadata now; bridged sites always use the
    virtual domain so the host spider never tries to scrape the real tracker.
    """
    candidates: List[str] = []
    for key in ("baseUrl", "base_url", "siteUrl", "site_url"):
        value = indexer.get(key)
        if isinstance(value, str):
            candidates.append(value)
    urls = indexer.get("indexerUrls")
    if isinstance(urls, str):
        candidates.append(urls)
    elif isinstance(urls, list):
        candidates.extend(item for item in urls if isinstance(item, str))
    fields = indexer.get("fields")
    if isinstance(fields, list):
        for field in fields:
            if not isinstance(field, dict):
                continue
            if str(field.get("name") or "").strip().lower() not in _BASE_URL_FIELD_NAMES:
                continue
            value = field.get("value")
            if isinstance(value, str):
                candidates.append(value)
    for raw in candidates:
        text = raw.strip()
        if not text:
            continue
        if not text.lower().startswith(("http://", "https://")):
            text = "https://" + text
        parsed = urlsplit(text)
        if parsed.scheme not in ("http", "https") or not _public_like_host(parsed.hostname or ""):
            continue
        return f"{parsed.scheme.lower()}://{parsed.netloc}/"
    return ""


def site_identity(indexer: Mapping[str, Any]) -> Tuple[str, str]:
    """Always use a virtual domain, as the Jackett bridge does."""
    indexer_id = str(indexer.get("id") or "").strip()
    return virtual_domain(indexer_id), virtual_site_url(indexer_id)


def build_site_payload(
    indexer: Mapping[str, Any],
    *,
    plugin_name: str,
    name_prefix: str = DEFAULT_NAME_PREFIX,
    priority: int = DEFAULT_SITE_PRIORITY,
    proxy: bool = False,
    host: str = "",
    api_key: str = "",
    result_num: int = DEFAULT_RESULT_NUM,
    categories: Iterable[Any] = DEFAULT_CATEGORIES,
    managed_instance: str = "",
) -> Dict[str, Any]:
    """Build one v3 ``Site`` row, field-for-field compatible with JackettBridge."""
    indexer_id = str(indexer.get("id") or "").strip()
    name = str(indexer.get("name") or "").strip() or f"Prowlarr-{indexer_id}"
    privacy = str(indexer.get("privacy") or "unknown").strip().lower()
    domain, url = site_identity(indexer)
    return {
        "name": f"{name_prefix}{name}",
        "domain": domain,
        "url": url,
        "pri": priority,
        "public": 1 if privacy == "public" else 0,
        "proxy": 1 if proxy else 0,
        "rss": torznab_rss_url(indexer_id, host, api_key,
                               categories=categories, limit=result_num),
        "render": 0,
        "timeout": DEFAULT_SITE_TIMEOUT,
        "is_active": True,
        "note": {
            "managed_by": plugin_name,
            "managed_instance": managed_instance or plugin_name,
            "indexer_id": indexer_id,
            "privacy": privacy,
            "source": "prowlarr",
            "tracker_url": extract_base_url(indexer),
        },
    }


def build_indexer_config(
    indexer: Mapping[str, Any],
    *,
    plugin_name: str,
    name_prefix: str = DEFAULT_NAME_PREFIX,
    proxy: bool = False,
    host: str = "",
    api_key: str = "",
    result_num: int = DEFAULT_RESULT_NUM,
    categories: Iterable[Any] = DEFAULT_CATEGORIES,
) -> Dict[str, Any]:
    """Virtual indexer for ``SitesHelper.add_indexer`` (JackettBridge shape)."""
    indexer_id = str(indexer.get("id") or "").strip()
    indexer_name = str(indexer.get("name") or "").strip() or f"Prowlarr-{indexer_id}"
    privacy = str(indexer.get("privacy") or "").strip().lower() or "unknown"
    domain, _ = site_identity(indexer)
    return {
        "id": f"{plugin_name}-{indexer_id}",
        "name": f"{name_prefix}{indexer_name}",
        "origin_name": indexer_name,
        "indexer_id": indexer_id,
        "url": newznab_endpoint(indexer_id, host),
        "rss": torznab_rss_url(indexer_id, host, api_key,
                               categories=categories, limit=result_num),
        "domain": domain,
        "public": privacy == "public",
        "privacy": privacy,
        "proxy": bool(proxy),
        "result_num": result_num,
        "timeout": DEFAULT_SITE_TIMEOUT,
        "parser": plugin_name,
        "plugin": plugin_name,
        "category": {"movie": [2000], "tv": [5000], "music": [3000]},
        # An empty search block makes the host spider skip the virtual domain;
        # results come from this plugin's resource-source channel instead.
        "search": {},
        "browse": {"path": ""},
        "torrents": {"list": {"selector": ""}, "fields": {}},
    }


def build_site_payloads(
    indexers: Iterable[Mapping[str, Any]], **kwargs: Any
) -> List[Dict[str, Any]]:
    payloads: List[Dict[str, Any]] = []
    seen = set()
    for indexer in indexers:
        payload = build_site_payload(indexer, **kwargs)
        domain = payload["domain"]
        if domain in seen:
            continue
        seen.add(domain)
        payloads.append(payload)
    return payloads


def build_indexer_configs(
    indexers: Iterable[Mapping[str, Any]], **kwargs: Any
) -> Dict[str, Dict[str, Any]]:
    return {
        config["domain"]: config
        for config in (build_indexer_config(indexer, **kwargs) for indexer in indexers)
    }


def is_managed_site(row: Any, plugin_name: str) -> bool:
    """Only sites explicitly stamped by this plugin may be modified/removed."""
    note = getattr(row, "note", None)
    return isinstance(note, dict) and str(note.get("managed_by") or "") == plugin_name


def indexer_config_matches(exists: Any, desired: Mapping[str, Any]) -> bool:
    """Compare only the fields the plugin owns, as JackettBridge does.

    The host merges a registered indexer with its Site row and rewrites
    ``id``/``name``/``url``/``domain``; comparing those would report a change
    on every sync and re-register the whole catalog each time.
    """
    if not isinstance(exists, Mapping):
        return False
    exists_domain = exists.get("domain")
    if isinstance(exists_domain, str):
        exists_domain = normalize_domain(exists_domain)
    wanted_domain = normalize_domain(desired.get("domain"))
    if exists_domain is not None and exists_domain != wanted_domain:
        return False
    for key in ("rss", "privacy", "parser", "plugin", "result_num", "timeout"):
        if key in exists and exists.get(key) != desired.get(key):
            return False
    for key in ("public", "proxy", "search"):
        if key in exists and bool(exists.get(key)) != bool(desired.get(key)):
            return False
    exists_category = exists.get("category")
    desired_category = desired.get("category")
    if "category" in exists:
        if isinstance(exists_category, dict) and isinstance(desired_category, dict):
            if set(exists_category) != set(desired_category):
                return False
        elif bool(exists_category) != bool(desired_category):
            return False
    return True


def _changed_fields(row: Any, payload: Mapping[str, Any]) -> Dict[str, Any]:
    return {
        key: value
        for key, value in payload.items()
        if getattr(row, key, _MISSING) != value
    }


def plan_site_sync(
    rows: Iterable[Any],
    payloads: Iterable[Mapping[str, Any]],
    *,
    plugin_name: str,
    cleanup: bool = True,
    cleanup_legacy: bool = False,
) -> Dict[str, Any]:
    """Diff current Site rows against desired bridged sites (pure)."""
    existing: Dict[str, Tuple[Any, Any]] = {}
    for row in rows:
        domain = normalize_domain(getattr(row, "domain", None))
        site_id = getattr(row, "id", None)
        if domain and site_id is not None and domain not in existing:
            existing[domain] = (site_id, row)

    desired: Dict[str, Dict[str, Any]] = {}
    for payload in payloads:
        domain = normalize_domain(payload.get("domain"))
        if domain:
            desired[domain] = dict(payload)

    create: List[Dict[str, Any]] = []
    update: List[Tuple[Any, Dict[str, Any]]] = []
    skipped: List[str] = []
    for domain, payload in desired.items():
        if domain not in existing:
            create.append(payload)
            continue
        site_id, row = existing[domain]
        if not is_managed_site(row, plugin_name):
            # A user-owned site already uses this domain key.
            skipped.append(domain)
            continue
        changes = _changed_fields(row, payload)
        if changes:
            update.append((site_id, changes))

    delete: List[Any] = []
    if cleanup:
        for domain, (site_id, row) in existing.items():
            if domain in desired:
                continue
            if is_managed_site(row, plugin_name) or (
                cleanup_legacy and is_legacy_virtual_domain(domain)
            ):
                delete.append(site_id)

    return {
        "create": create,
        "update": update,
        "delete": delete,
        "skipped": skipped,
        "domains": tuple(desired),
    }


def plan_search_sites(
    selected: Optional[Iterable[Any]],
    managed_ids: Iterable[Any],
    removed_ids: Iterable[Any],
) -> Tuple[List[Any], bool]:
    """Merge managed site ids into SystemConfigKey.IndexerSites (v2 semantics)."""
    original = [item for item in (selected or [])]
    removed = {str(value) for value in removed_ids}
    managed = {str(value) for value in managed_ids}
    cleaned = [
        value for value in original
        if str(value) not in removed and str(value) not in managed
    ]
    result = cleaned + [value for value in managed_ids]
    return result, result != original


def managed_site_ids(rows: Iterable[Any], domains: Iterable[str], plugin_name: str) -> List[Any]:
    """Collect ids of managed sites for the desired domains, preserving row order."""
    wanted = {normalize_domain(domain) for domain in domains}
    return [
        getattr(row, "id")
        for row in rows
        if normalize_domain(getattr(row, "domain", None)) in wanted
        and is_managed_site(row, plugin_name)
        and getattr(row, "id", None) is not None
    ]
