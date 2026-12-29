# _*_ coding: utf-8 _*_
"""MoviePilot v3 plugin resource source backed by Prowlarr.

Besides aggregating search results, the plugin mirrors the eligible Prowlarr
indexers into MoviePilot v3 站点管理 (Site table) whenever the indexer
catalog is refreshed (立即运行一次 / cron / startup).
"""
from __future__ import annotations

import copy
import threading
import time
from typing import Any, Dict, List, Mapping, Optional, Tuple

from apscheduler.triggers.cron import CronTrigger
from fastapi.concurrency import run_in_threadpool

from app.core.config import settings
from app.log import logger
from app.plugins import _PluginBase
from app.domain.context import TorrentInfo
from app.schemas.types import MediaSource

from .client import DEFAULT_SEARCH_TIMEOUT, ProwlarrClient, ProwlarrError, normalize_search_timeout
from .mapping import infer_category, normalize_imdb_id, normalize_pubdate, volume_factors
from . import selection, sitesync


class ProwlarrExtend(_PluginBase):
    plugin_name = "ProwlarrExtend"
    plugin_desc = "扩展检索以支持Prowlarr站点资源，并自动同步索引器到站点管理"
    plugin_icon = "Prowlarr.png"
    plugin_version = "3.1.2"
    plugin_author = "milikii"
    author_url = "https://github.com/milikii"
    plugin_label = ""
    plugin_config_prefix = "prowlarr_extend_"
    plugin_order = 16
    auth_level = 1

    _DEFAULT_CRON = "0 0 * * *"
    _SEARCH_PAGE_SIZE = 100
    # One reference publishes selected indexers, the full catalog and its validity
    # together. Readers never observe half of a successful directory refresh.
    _snapshot: Tuple[tuple, tuple, bool] = ((), (), False)
    _site_sync_status: Dict[str, Any] = {}
    _enabled = False

    def init_plugin(self, config: Optional[Mapping[str, Any]] = None):
        self.stop_service()
        self._lock = getattr(self, "_lock", None) or threading.RLock()
        saved = self.get_config() or {}
        values = {**self._defaults(), **saved, **dict(config or {})}
        host = str(values.get("host") or "").strip().rstrip("/")
        if host and "://" not in host:
            host = "http://" + host
        values["host"] = host
        values["api_key"] = str(values.get("api_key") or "").strip()
        values["search_timeout"] = normalize_search_timeout(values.get("search_timeout"))
        values["selected_indexers"] = selection.normalize_selected_indexers(
            values.get("selected_indexers"), self.plugin_name
        )
        values["indexer_catalog"] = selection.normalize_indexer_catalog(
            values.get("indexer_catalog")
        ) or selection.normalize_indexer_catalog(saved.get("indexer_catalog"))
        values["cron"] = values.get("cron") or self._DEFAULT_CRON
        if values["cron"] == "0 0 */24 * *":
            values["cron"] = self._DEFAULT_CRON
        values["site_name_prefix"] = str(values.get("site_name_prefix") or sitesync.DEFAULT_NAME_PREFIX)[:32]
        # 3.1.0 的默认值是 999（排在现有站点之后）；3.1.1 起与 JackettBridge
        # 对齐为 0，把旧默认值迁移掉，用户手动设的其它值保持不变。
        if self._normalize_site_priority(values.get("site_priority")) == 999:
            values["site_priority"] = sitesync.DEFAULT_SITE_PRIORITY
        values["site_priority"] = self._normalize_site_priority(values.get("site_priority"))
        for key in ("sync_sites", "cleanup_sites", "cleanup_legacy_sites",
                    "sync_search_sites"):
            values[key] = self._as_bool(values.get(key))

        with self._lock:
            self._config = values
            self._enabled = bool(values["enabled"])
            self._generation = object()
            self._stop_event = threading.Event()
            self._snapshot = ((), tuple(values["indexer_catalog"]), False)
            self._site_sync_status = {"enabled": bool(values["sync_sites"]),
                                      "available": False, "last_sync": None}
            self._client = ProwlarrClient(
                host,
                values["api_key"],
                user_agent=settings.USER_AGENT,
                proxies=settings.PROXY if values["proxy"] else None,
                timeout=values["search_timeout"],
            )
            run_once = bool(values["onlyonce"])
            values["onlyonce"] = False
            if run_once or values["cron"] != saved.get("cron", self._DEFAULT_CRON):
                self.update_config(dict(values))

        if host and values["api_key"]:
            if run_once:
                # 立即运行一次：同步刷新目录并写入站点管理，用户保存配置后立即可见。
                self.sync_indexers()
            else:
                self._init_thread = threading.Thread(
                    target=self.sync_indexers,
                    daemon=True,
                    name="ProwlarrExtendInitSync",
                )
                self._init_thread.start()

    @staticmethod
    def _as_bool(value: Any) -> bool:
        if isinstance(value, str):
            return value.strip().lower() in ("true", "1", "yes", "on")
        return bool(value)

    @staticmethod
    def _normalize_site_priority(value: Any) -> int:
        try:
            priority = int(float(value))
        except (TypeError, ValueError, OverflowError):
            priority = sitesync.DEFAULT_SITE_PRIORITY
        return max(0, min(9999, priority))

    @staticmethod
    def _defaults() -> Dict[str, Any]:
        return {
            "host": "", "api_key": "", "cron": "0 0 * * *",
            "enabled": False, "proxy": False, "onlyonce": False,
            "search_timeout": DEFAULT_SEARCH_TIMEOUT,
            "selected_indexers": [], "indexer_catalog": [],
            "sync_sites": True, "cleanup_sites": True,
            "cleanup_legacy_sites": False, "sync_search_sites": False,
            "site_name_prefix": sitesync.DEFAULT_NAME_PREFIX,
            "site_priority": sitesync.DEFAULT_SITE_PRIORITY,
        }

    @staticmethod
    def _indexer_id(indexer: Dict[str, Any]) -> str:
        value = str(indexer.get("id") or "").strip()
        return value if value.isdigit() and int(value) > 0 else ""

    @classmethod
    def _eligible_indexers(cls, raw: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        eligible = []
        seen = set()
        for item in raw:
            indexer_id = cls._indexer_id(item)
            name = str(item.get("name") or item.get("definitionName") or "").strip()
            if not indexer_id or not name or indexer_id in seen:
                continue
            if item.get("enable") is False or item.get("supportsSearch") is False:
                continue
            protocol = item.get("protocol")
            if isinstance(protocol, str) and protocol.lower() != "torrent":
                continue
            seen.add(indexer_id)
            eligible.append({
                "id": indexer_id, "name": name,
                "privacy": str(item.get("privacy") or "unknown").lower(),
                "base_url": sitesync.extract_base_url(item),
            })
        return eligible

    def _refresh_snapshot(
        self,
        client: ProwlarrClient,
        generation: object,
        selected: List[str],
        *,
        deadline: Optional[float] = None,
        persist: bool = True,
    ) -> bool:
        try:
            eligible = self._eligible_indexers(client.get_indexers(deadline=deadline))
        except ProwlarrError:
            logger.warning(f"【{self.plugin_name}】索引器刷新失败，保留上次成功快照")
            return False
        catalog = selection.normalize_indexer_catalog(eligible)
        chosen = selection.apply_indexer_selection(eligible, selected, self._indexer_id)
        snapshot = (tuple(chosen), tuple(catalog), True)
        with self._lock:
            if generation is not self._generation or self._stop_event.is_set():
                return False
            self._snapshot = snapshot
            self._config["indexer_catalog"] = catalog
            if persist:
                self.update_config(dict(self._config))
        logger.info(
            f"【{self.plugin_name}】索引器目录更新：可用 {len(catalog)} 个，"
            f"选择 {len(chosen)} 个"
        )
        # A valid empty directory is a successful refresh, unlike an HTTP failure.
        return True

    def sync_indexers(self) -> bool:
        """Refresh the Prowlarr catalog and mirror indexers into 站点管理."""
        if not hasattr(self, "_client"):
            return False
        with self._lock:
            client, generation = self._client, self._generation
            selected = list(self._config["selected_indexers"])
            if self._stop_event.is_set():
                return False
        if not self._refresh_snapshot(client, generation, selected):
            # A failed directory must never delete existing bridged sites.
            return False
        with self._lock:
            if generation is not self._generation or self._stop_event.is_set():
                return False
            snapshot, config = self._snapshot, dict(self._config)
        self._apply_site_sync(snapshot[0], config, generation)
        return True

    @staticmethod
    def _site_oper():
        """v3 host plugin-facing Site CRUD entry; None on incompatible hosts."""
        try:
            from app.db.oper.site import SiteOper
            return SiteOper()
        except Exception as exc:
            logger.warning(f"【ProwlarrExtend】宿主 SiteOper 不可用，跳过站点管理同步：{exc}")
            return None

    def _apply_site_sync(
        self, indexers: Tuple[Dict[str, Any], ...], config: Dict[str, Any], generation: object
    ) -> Dict[str, Any]:
        status: Dict[str, Any] = {
            "enabled": bool(config.get("sync_sites")), "available": False,
            "created": 0, "updated": 0, "removed": 0,
            "total": 0, "skipped": [], "last_sync": None, "error": None,
            "search_sites_synced": False,
            "indexers_registered": 0, "indexers_updated": 0, "indexer_configs": 0,
        }
        if not status["enabled"] or not self.get_state():
            with self._lock:
                if generation is self._generation:
                    self._site_sync_status = status
            return status

        oper = self._site_oper()
        if oper is None:
            status["error"] = "宿主未提供 SiteOper（需 MoviePilot v3）"
            with self._lock:
                if generation is self._generation:
                    self._site_sync_status = status
            return status
        status["available"] = True

        bridge_kwargs = {
            "plugin_name": self.plugin_name,
            "name_prefix": str(config.get("site_name_prefix") or sitesync.DEFAULT_NAME_PREFIX),
            "proxy": bool(config.get("proxy")),
            "host": str(config.get("host") or ""),
            "api_key": str(config.get("api_key") or ""),
        }
        payloads = sitesync.build_site_payloads(
            indexers,
            priority=self._normalize_site_priority(config.get("site_priority")),
            managed_instance=str(getattr(self, "plugin_instance_id", None) or self.__class__.__name__),
            **bridge_kwargs,
        )
        try:
            rows = oper.list_order_by_pri() or []
            plan = sitesync.plan_site_sync(
                rows, payloads, plugin_name=self.plugin_name,
                cleanup=bool(config.get("cleanup_sites")),
                cleanup_legacy=bool(config.get("cleanup_legacy_sites")),
            )
            created, updated, removed, failed = [], [], [], []
            for payload in plan["create"]:
                try:
                    result = oper.add(**payload)
                    ok = result[0] if isinstance(result, tuple) else bool(result)
                except Exception as exc:  # one bad row must not abort the batch
                    ok, message = False, str(exc)
                else:
                    message = result[1] if isinstance(result, tuple) and len(result) > 1 else ""
                if ok:
                    created.append(payload["domain"])
                else:
                    failed.append(f"{payload['domain']}: {message}")
            for site_id, changes in plan["update"]:
                try:
                    oper.update(site_id, changes)
                    updated.append(site_id)
                except Exception as exc:
                    failed.append(f"update#{site_id}: {exc}")
            for site_id in plan["delete"]:
                try:
                    oper.delete(site_id)
                    removed.append(site_id)
                except Exception as exc:
                    failed.append(f"delete#{site_id}: {exc}")

            registered = self._register_indexers(indexers, bridge_kwargs)
            if created or updated or removed or registered["registered"] or registered["updated"]:
                self._notify_site_updated()
            rows_after = oper.list_order_by_pri() or []
            site_ids = sitesync.managed_site_ids(
                rows_after, plan["domains"], self.plugin_name
            )
            if config.get("sync_search_sites"):
                self._sync_search_sites(site_ids, removed)
                status["search_sites_synced"] = True

            errors = list(failed)
            if registered["error"]:
                errors.append(f"虚拟索引器注册：{registered['error']}")
            status.update({
                "created": len(created), "updated": len(updated),
                "removed": len(removed), "total": len(site_ids),
                "skipped": list(plan["skipped"]), "last_sync": time.time(),
                "error": "；".join(errors) if errors else None,
                "indexers_registered": registered["registered"],
                "indexers_updated": registered["updated"],
                "indexer_configs": registered["configs"],
            })
            logger.info(
                f"【{self.plugin_name}】站点管理同步完成：新增 {len(created)} 个、"
                f"更新 {len(updated)} 个、移除 {len(removed)} 个，当前托管 {len(site_ids)} 个；"
                f"虚拟索引器注册 {registered['registered']} 个、更新 {registered['updated']} 个"
            )
            if plan["skipped"]:
                logger.info(
                    f"【{self.plugin_name}】以下域名已存在用户自有站点，未覆盖：{plan['skipped']}"
                )
        except Exception as exc:
            status["last_sync"] = time.time()
            status["error"] = str(exc)
            logger.error(f"【{self.plugin_name}】站点管理同步失败：{exc}")
        with self._lock:
            if generation is self._generation:
                self._site_sync_status = status
        return status

    def _register_indexers(self, indexers: Tuple[Dict[str, Any], ...],
                            kwargs: Dict[str, Any]) -> Dict[str, Any]:
        """Register virtual indexers with SitesHelper, as JackettBridge does.

        Without this registration the host's site catalog does not know the
        ``prowlarr-*.extend`` domains, so the site rows are display-only.
        A missing/incompatible helper must never abort the site-table sync.
        """
        stats: Dict[str, Any] = {"registered": 0, "updated": 0, "configs": 0, "error": None}
        try:
            try:
                from app.sdk.network import SitesHelper
            except ImportError:
                from app.application.site.sites import SitesHelper
            helper = SitesHelper()
            if int(getattr(helper, "auth_level", 0) or 0) < 1:
                stats["error"] = "站点索引助手尚未完成用户认证"
                return stats
            if not hasattr(helper, "add_indexer"):
                stats["error"] = "宿主 SitesHelper 未提供 add_indexer"
                return stats
            configs = sitesync.build_indexer_configs(indexers, **kwargs)
            stats["configs"] = len(configs)
            for domain, config in configs.items():
                exists = helper.get_indexer(domain)
                if not exists:
                    helper.add_indexer(domain, copy.deepcopy(config))
                    stats["registered"] += 1
                elif not sitesync.indexer_config_matches(exists, config):
                    helper.add_indexer(domain, copy.deepcopy(config))
                    stats["updated"] += 1
        except Exception as exc:
            stats["error"] = str(exc)
            logger.warning(f"【{self.plugin_name}】虚拟索引器注册失败，站点记录不受影响：{exc}")
        return stats

    def _notify_site_updated(self):
        """Let the host refresh its site cache after a successful write."""
        try:
            from app.schemas.types import EventType
            manager = getattr(self, "eventmanager", None)
            if manager is not None and hasattr(manager, "send_event"):
                manager.send_event(EventType.SiteUpdated, {"plugin_id": self.plugin_name})
        except Exception as exc:
            logger.warning(f"【{self.plugin_name}】站点更新事件发送失败：{exc}")

    def _sync_search_sites(self, site_ids: List[Any], removed_ids: List[Any]):
        """Optionally add managed sites to SystemConfigKey.IndexerSites."""
        try:
            from app.schemas.types import SystemConfigKey
            manager = getattr(self, "systemconfig", None)
            if manager is None:
                return
            selected = manager.get(SystemConfigKey.IndexerSites) or []
            if not selected:
                return
            merged, changed = sitesync.plan_search_sites(selected, site_ids, removed_ids)
            if changed:
                manager.set(SystemConfigKey.IndexerSites, merged)
                logger.info(
                    f"【{self.plugin_name}】已同步 {len(site_ids)} 个桥接站点到搜索站点范围"
                )
        except Exception as exc:
            logger.warning(f"【{self.plugin_name}】搜索站点范围同步失败：{exc}")

    def get_service(self) -> List[Dict[str, Any]]:
        if not self.get_state():
            return []
        cron = self._config["cron"]
        try:
            trigger = CronTrigger.from_crontab(cron)
        except (TypeError, ValueError) as exc:
            logger.error(f"【{self.plugin_name}】更新周期 {cron!r} 无效：{exc}")
            return []
        return [{
            "id": "ProwlarrExtendRefresh", "name": "Prowlarr 索引刷新",
            "trigger": trigger, "func": self.sync_indexers, "kwargs": {},
        }]

    def get_state(self) -> bool:
        return bool(self._enabled)

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_module(self) -> Dict[str, Any]:
        return {
            "search_torrents": self.search_torrents,
            "async_search_torrents": self.async_search_torrents,
        }

    def stop_service(self):
        stop = getattr(self, "_stop_event", None)
        if stop is not None:
            stop.set()
        worker = getattr(self, "_init_thread", None)
        if worker is not None and worker.is_alive() and worker is not threading.current_thread():
            worker.join(timeout=1)

    @staticmethod
    def get_cat(mtype: Any = None) -> List[int]:
        name = getattr(mtype, "name", "")
        value = getattr(mtype, "value", mtype)
        if name == "MOVIE" or value in ("电影", "Movie", "movie", "MOVIE"):
            return [2000]
        if name == "TV" or value in ("电视剧", "TV", "tv"):
            return [5000]
        return [2000, 5000]

    def search_torrents(
        self, site: dict, keyword: str, mtype: Any = None, page: Optional[int] = 0
    ) -> List[TorrentInfo]:
        # The v3 resource-source dispatcher supplies {}. Ordinary site searches
        # belong to the host's separate site-search path.
        if site or not keyword or not self.get_state() or not hasattr(self, "_client"):
            return []
        started = time.monotonic()
        with self._lock:
            client, generation = self._client, self._generation
            selected = list(self._config["selected_indexers"])
            snapshot = self._snapshot
            proxy = bool(self._config["proxy"])
            if self._stop_event.is_set():
                return []
        # The initial catalog fetch, when needed, and the aggregate search share
        # this deadline. Adding indexers never multiplies the total waiting time.
        deadline = started + client.timeout
        if not snapshot[2]:
            if not self._refresh_snapshot(
                client, generation, selected, deadline=deadline, persist=False
            ):
                return []
            with self._lock:
                if generation is not self._generation or self._stop_event.is_set():
                    return []
                snapshot = self._snapshot
        indexers = snapshot[0]
        if not indexers:
            logger.info(f"【{self.plugin_name}】当前选择没有可用 Torrent 索引器")
            return []
        names = {item["id"]: item["name"] for item in indexers}
        try:
            page_number = max(0, int(page or 0))
        except (TypeError, ValueError, OverflowError):
            page_number = 0
        try:
            entries = client.search(
                list(names), keyword, categories=self.get_cat(mtype), page=page_number,
                page_size=self._SEARCH_PAGE_SIZE, deadline=deadline,
            )
        except ProwlarrError:
            return []

        results: List[TorrentInfo] = []
        seen = set()
        for entry in entries:
            if time.monotonic() >= deadline:
                logger.warning(f"【{self.plugin_name}】结果映射达到总截止时间，保留已映射结果")
                break
            indexer_id = str(entry.get("indexerId") or "").strip()
            indexer_name = str(entry.get("indexer") or entry.get("indexerName") or "").strip()
            if not indexer_id:
                matches = [key for key, name in names.items() if name == indexer_name]
                if len(matches) == 1:
                    indexer_id = matches[0]
                elif len(names) == 1:
                    indexer_id = next(iter(names))
            if indexer_id not in names:
                logger.warning(
                    f"【{self.plugin_name}】跳过不在选择范围或身份不明确的结果："
                    f"indexerId={indexer_id!r} indexer={indexer_name!r}"
                )
                continue
            enclosure = entry.get("downloadUrl") or entry.get("magnetUrl")
            if not entry.get("title") or not enclosure:
                logger.warning(f"【{self.plugin_name}】索引器 {names[indexer_id]} 的结果缺少标题或下载链接")
                continue
            # Deduplicate within an indexer. The same torrent from another
            # indexer keeps its own identity, URL and volume factors.
            identity = (indexer_id, str(entry.get("guid") or enclosure))
            if identity in seen:
                continue
            try:
                categories = entry.get("categories") or []
                if not isinstance(categories, list):
                    categories = []
                labels = [
                    category["name"] for category in categories
                    if isinstance(category, dict) and category.get("name")
                ]
                download_factor, upload_factor = volume_factors(entry)
                imdb_id = normalize_imdb_id(entry.get("imdbId"))
                torrent = TorrentInfo(
                    site_name=indexer_name or names[indexer_id],
                    site_cookie=None,
                    site_ua=settings.USER_AGENT,
                    site_proxy=proxy,
                    site_order=0,
                    site_downloader=None,
                    title=entry.get("title"),
                    enclosure=enclosure,
                    description=entry.get("sortTitle"),
                    size=entry.get("size"),
                    seeders=entry.get("seeders"),
                    peers=entry.get("leechers"),
                    grabs=entry.get("grabs"),
                    pubdate=normalize_pubdate(entry.get("publishDate")),
                    page_url=entry.get("infoUrl") or entry.get("guid"),
                    media_source=MediaSource.IMDb if imdb_id else None,
                    media_id=imdb_id,
                    labels=labels,
                    category=infer_category(categories),
                    downloadvolumefactor=download_factor,
                    uploadvolumefactor=upload_factor,
                )
            except (TypeError, ValueError) as exc:
                logger.warning(
                    f"【{self.plugin_name}】索引器 {names[indexer_id]} 结果映射失败：{exc}"
                )
                continue
            seen.add(identity)
            results.append(torrent)
        with self._lock:
            if generation is not self._generation or self._stop_event.is_set():
                return []
        logger.info(
            f"【{self.plugin_name}】聚合检索完成：{len(indexers)} 个索引器，"
            f"{len(results)} 条，关键词={keyword!r}，"
            f"耗时={int((time.monotonic() - started) * 1000)}ms"
        )
        return results

    async def async_search_torrents(
        self, site: dict, keyword: str, mtype: Any = None, page: Optional[int] = 0
    ) -> List[TorrentInfo]:
        return await run_in_threadpool(
            self.search_torrents, site=site, keyword=keyword, mtype=mtype, page=page
        )

    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {"path": "/test", "endpoint": self.test_connection, "methods": ["GET"],
             "auth": "apikey", "summary": "测试 Prowlarr 连接"},
            {"path": "/status", "endpoint": self.api_status, "methods": ["GET"],
             "auth": "apikey", "summary": "获取 ProwlarrExtend 同步状态"},
            {"path": "/sync", "endpoint": self.api_sync, "methods": ["POST"],
             "auth": "apikey", "summary": "刷新索引器并同步站点管理"},
        ]

    def api_sync(self) -> Dict[str, Any]:
        """Manually trigger the same path as 立即运行一次 / cron."""
        ok = self.sync_indexers()
        with self._lock:
            status = dict(self._site_sync_status)
        return {"success": bool(ok), "site_sync": status,
                "message": "索引器已刷新并同步站点管理" if ok else "索引器刷新失败，站点管理未改动"}

    def test_connection(self) -> Dict[str, Any]:
        if not hasattr(self, "_client"):
            return {"success": False, "message": "插件尚未初始化", "host": ""}
        with self._lock:
            client = self._client
            selected = list(self._config["selected_indexers"])
        try:
            probe = client.probe_connection()
            eligible = self._eligible_indexers(probe["indexers"])
            chosen = selection.apply_indexer_selection(eligible, selected, self._indexer_id)
        except ProwlarrError as exc:
            return {
                "success": False, "message": f"连接失败：{exc}",
                "host": client.host, "error": exc.kind, "status_code": exc.status_code,
            }
        return {
            "success": True,
            "message": f"连接成功，可用 Torrent 索引器 {len(eligible)} 个，当前选择 {len(chosen)} 个",
            "host": client.host,
            "version": str(probe["status"].get("version") or probe["status"].get("appName") or ""),
            "indexers": len(chosen), "available": len(eligible),
            "selected": selected, "authoritative": True,
        }

    def api_status(self) -> Dict[str, Any]:
        if not hasattr(self, "_config"):
            return {"enabled": False, "authoritative": False, "indexers": 0}
        with self._lock:
            snapshot = self._snapshot
            config = dict(self._config)
            site_sync = dict(self._site_sync_status)
            site_domains = [sitesync.site_identity(item)[0] for item in snapshot[0]]
        return {
            "enabled": self.get_state(), "host": config["host"],
            "proxy": bool(config["proxy"]), "cron": config["cron"],
            "indexers": len(snapshot[0]), "available": len(snapshot[1]),
            "selected_indexers": list(config["selected_indexers"]),
            "search_timeout": config["search_timeout"], "authoritative": snapshot[2],
            "indexer_names": [item["name"] for item in snapshot[0]],
            "site_sync": site_sync, "site_domains": site_domains,
        }

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        catalog = self._snapshot[1]
        fields = [
            ("VSwitch", {"model": "enabled", "label": "启用插件"}, 4),
            ("VSwitch", {"model": "proxy", "label": "使用代理服务器"}, 4),
            ("VSwitch", {"model": "onlyonce", "label": "立即运行一次",
                         "hint": "打开后立即刷新索引器目录，并把索引器写入 MoviePilot 站点管理"}, 6),
            ("VSwitch", {"model": "sync_sites", "label": "同步到站点管理",
                         "hint": "按 JackettBridge 格式创建虚拟域名 + Prowlarr Newznab RSS 站点，并注册虚拟索引器"}, 4),
            ("VSwitch", {"model": "cleanup_sites", "label": "清理失效站点",
                         "hint": "移除本插件托管、但已不在索引器目录中的站点"}, 4),
            ("VSwitch", {"model": "sync_search_sites", "label": "加入搜索站点范围",
                         "hint": "把桥接站点写入 IndexerSites；v3 搜索由插件资源源负责，通常无需开启"}, 4),
            ("VSwitch", {"model": "cleanup_legacy_sites", "label": "清理 v2 残留站点",
                         "hint": "额外清理旧版虚拟域名 *.prowlarr.extend 站点"}, 6),
            ("VTextField", {"model": "site_name_prefix", "label": "站点名前缀",
                            "placeholder": sitesync.DEFAULT_NAME_PREFIX,
                            "hint": "与 JackettBridge- 前缀对应，默认为 ProwlarrExtend-"}, 6),
            ("VTextField", {"model": "site_priority", "label": "站点优先级",
                            "type": "number", "placeholder": str(sitesync.DEFAULT_SITE_PRIORITY),
                            "hint": "数值越小越靠前，默认 0（与 JackettBridge 一致）"}, 6),
            ("VTextField", {"model": "cron", "label": "更新周期",
                            "placeholder": self._DEFAULT_CRON,
                            "hint": "索引列表更新周期，支持5位cron表达式，默认每天零点运行一次"}, 6),
            ("VTextField", {"model": "host", "label": "Prowlarr地址",
                            "placeholder": "http://127.0.0.1:9696",
                            "hint": "Prowlarr访问地址和端口，如为https需加https://前缀"}, 6),
            ("VTextField", {"model": "api_key", "label": "Api Key",
                            "hint": "在Prowlarr->Settings->General->Security->API Key中获取"}, 6),
            ("VTextField", {"model": "search_timeout", "label": "搜索超时（秒）",
                            "type": "number", "placeholder": str(DEFAULT_SEARCH_TIMEOUT),
                            "hint": "整轮搜索总超时，包含目录获取与聚合检索，范围 5-120 秒"}, 6),
            ("VSelect", {"model": "selected_indexers", "label": "桥接索引器",
                         "items": selection.indexer_select_items(catalog),
                         "multiple": True, "chips": True, "clearable": True,
                         "hint": "留空表示搜索全部可用索引器；先立即运行一次拉取列表后再多选"}, 12),
        ]
        columns = [
            {"component": "VCol", "props": {"cols": 12, "md": width},
             "content": [{"component": component, "props": props}]}
            for component, props, width in fields
        ]
        columns.append({
            "component": "VCol", "props": {"cols": 12},
            "content": [{"component": "VAlert", "props": {
                "type": "info", "variant": "tonal",
                "text": "请在 Prowlarr 添加可搜索的 Torrent 索引器并填写地址与 API Key，"
                        "打开「立即运行一次」保存后，索引器会自动出现在 MoviePilot 站点管理。"
                        "多选可限制搜索与桥接范围。连接测试：/api/v1/plugin/ProwlarrExtend/test，"
                        "手动同步：POST /api/v1/plugin/ProwlarrExtend/sync",
            }}],
        })
        return [{"component": "VForm", "content": [
            {"component": "VRow", "content": columns}
        ]}], self._defaults()

    def get_page(self) -> List[dict]:
        indexers, catalog, authoritative = self._snapshot
        summary = f"当前选择 {len(indexers)} 个索引器，目录 {len(catalog)} 个"
        if not authoritative:
            summary += "；尚未获取有效目录，请检查连接后刷新"
        elif not indexers:
            summary += "；当前没有可用 Torrent 索引器，请检查多选与 Prowlarr 配置"
        page = [{"component": "VAlert", "props": {
            "type": "info" if indexers else "warning", "variant": "tonal", "text": summary,
        }}]
        with self._lock:
            site_sync = dict(self._site_sync_status)
        if site_sync.get("enabled"):
            if site_sync.get("error"):
                site_text = f"站点管理同步异常：{site_sync['error']}"
            elif not site_sync.get("available"):
                site_text = "站点管理同步未运行：宿主未提供 SiteOper，或插件尚未加载/启用"
            else:
                site_text = (
                    f"站点管理同步：新增 {site_sync.get('created', 0)} 个、"
                    f"更新 {site_sync.get('updated', 0)} 个、"
                    f"移除 {site_sync.get('removed', 0)} 个，当前托管 {site_sync.get('total', 0)} 个"
                )
                if site_sync.get("skipped"):
                    site_text += f"；已存在用户自有站点，未覆盖：{', '.join(site_sync['skipped'])}"
            page.append({"component": "VAlert", "props": {
                "type": "warning" if site_sync.get("error") else "info",
                "variant": "tonal", "text": site_text,
            }})
        if indexers:
            page.append({"component": "VTable", "props": {"hover": True}, "content": [
                {"component": "thead", "content": [{"component": "tr", "content": [
                    {"component": "th", "text": title}
                    for title in ("索引器名称", "索引器 ID", "站点域名", "是否公开")
                ]}]},
                {"component": "tbody", "content": [
                    {"component": "tr", "content": [
                        {"component": "td", "text": item["name"]},
                        {"component": "td", "text": item["id"]},
                        {"component": "td", "text": sitesync.site_identity(item)[0]},
                        {"component": "td", "text": "是" if item["privacy"] == "public" else "否"},
                    ]} for item in indexers
                ]},
            ]})
        return page
