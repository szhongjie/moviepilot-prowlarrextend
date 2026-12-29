# 替身单测，非宿主契约测试。
"""v3 站点管理同步：纯逻辑 + 通过 SiteOper 替身的端到端同步路径。"""

import copy
import importlib.util
import json
import sys
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import requests


ROOT = Path(__file__).resolve().parents[1]
PLUGIN_PATH = ROOT / "plugins.v3" / "prowlarrextend"


class _Logger:
    def __getattr__(self, _name):
        return lambda *args, **kwargs: None


class _SystemConfig:
    def __init__(self):
        self.values = {}
        self.sets = []

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value):
        self.values[key] = value
        self.sets.append((key, value))


class _EventManager:
    def __init__(self):
        self.events = []

    def send_event(self, etype, data=None):
        self.events.append((etype, data))


class _PluginBase:
    def __init__(self):
        self.systemconfig = _SystemConfig()
        self.eventmanager = _EventManager()

    def get_config(self, *args, **kwargs):
        return {}

    def update_config(self, *args, **kwargs):
        return None


class _TorrentInfo:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class _MediaSource:
    IMDb = "imdb"


class _EventType:
    SiteUpdated = "site.updated"


class _SystemConfigKey:
    IndexerSites = "IndexerSites"


class _CronTrigger:
    @classmethod
    def from_crontab(cls, expression):
        return expression


class FakeSitesHelper:
    """最小可用的 app.sdk.network.SitesHelper 替身。"""

    registered = {}

    def __init__(self):
        self.auth_level = 1

    def get_indexer(self, domain):
        return FakeSitesHelper.registered.get(domain)

    def add_indexer(self, domain, config):
        FakeSitesHelper.registered[domain] = config


class FakeSiteOper:
    """最小可用的 app.db.oper.site.SiteOper 替身。"""

    rows = []
    next_id = 1

    def __init__(self):
        pass

    def list_order_by_pri(self):
        return sorted(self.rows, key=lambda row: getattr(row, "pri", 0))

    def add(self, **kwargs):
        if any(row.domain == kwargs.get("domain") for row in self.rows):
            return False, "站点已存在"
        row = SimpleNamespace(id=FakeSiteOper.next_id, **kwargs)
        FakeSiteOper.next_id += 1
        self.rows.append(row)
        return True, "新增站点成功"

    def update(self, sid, payload):
        for row in self.rows:
            if row.id == sid:
                for key, value in payload.items():
                    setattr(row, key, value)
                return row
        return None

    def delete(self, sid):
        FakeSiteOper.rows = [row for row in self.rows if row.id != sid]


def _import_stubs():
    modules = {}

    def module(name, **attrs):
        stub = types.ModuleType(name)
        stub.__dict__.update(attrs)
        modules[name] = stub

    async def run_in_threadpool(func, *args, **kwargs):
        return func(*args, **kwargs)

    module("apscheduler")
    module("apscheduler.triggers")
    module("apscheduler.triggers.cron", CronTrigger=_CronTrigger)
    module("fastapi")
    module("fastapi.concurrency", run_in_threadpool=run_in_threadpool)
    module("app")
    module("app.core")
    module("app.core.config", settings=SimpleNamespace(USER_AGENT="unittest", PROXY=None))
    module("app.log", logger=_Logger())
    module("app.plugins", _PluginBase=_PluginBase)
    module("app.domain")
    module("app.domain.context", TorrentInfo=_TorrentInfo)
    module("app.schemas")
    module("app.schemas.types", MediaSource=_MediaSource,
           EventType=_EventType, SystemConfigKey=_SystemConfigKey)
    module("app.db")
    module("app.db.oper")
    module("app.db.oper.site", SiteOper=FakeSiteOper)
    module("app.sdk")
    module("app.sdk.network", SitesHelper=FakeSitesHelper)
    return modules


class _Response:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code
        self.headers = {}
        self.text = json.dumps(payload, ensure_ascii=False)

    def __bool__(self):
        return self.status_code < 400

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def json(self):
        return copy.deepcopy(self.payload)


def _indexers():
    return [
        {"id": 1, "name": "BeyondHD", "enable": True, "supportsSearch": True,
         "protocol": "torrent", "privacy": "private",
         "indexerUrls": ["https://beyond-hd.me/"]},
        {"id": 2, "name": "PassThePopcorn", "enable": True, "supportsSearch": True,
         "protocol": "torrent", "privacy": "private",
         "fields": [{"name": "baseUrl", "value": "https://passthepopcorn.me/"}]},
        {"id": 3, "name": "NoUrlSite", "enable": True, "supportsSearch": True,
         "protocol": "torrent", "privacy": "public"},
        {"id": 4, "name": "Disabled", "enable": False, "protocol": "torrent"},
        {"id": 5, "name": "Usenet", "enable": True, "protocol": "usenet"},
        {"id": 6, "name": "NoSearch", "enable": True, "supportsSearch": False,
         "protocol": "torrent"},
        {"id": 7, "name": "DockerInternal", "enable": True, "supportsSearch": True,
         "protocol": "torrent", "indexerUrls": ["http://prowlarr:9696/"]},
    ]


class SiteSyncLogicTests(unittest.TestCase):
    """纯函数，无宿主依赖。"""

    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location(
            "_sitesync_logic_test", PLUGIN_PATH / "sitesync.py"
        )
        cls.ss = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.ss)

    def test_virtual_domain_is_always_used(self):
        self.assertEqual(self.ss.site_identity({"id": "1", "indexerUrls": ["https://www.beyond-hd.me/torrents.php"]}),
                         ("prowlarr-1.extend", "https://prowlarr-1.extend/"))
        self.assertEqual(self.ss.site_identity({"id": "3"}),
                         ("prowlarr-3.extend", "https://prowlarr-3.extend/"))
        self.assertEqual(self.ss.extract_base_url(
            {"id": "7", "indexerUrls": ["https://www.beyond-hd.me/torrents.php"]}),
            "https://www.beyond-hd.me/")
        self.assertEqual(self.ss.normalize_domain("https://WWW.Abc.ORG:443/x"), "abc.org")
        self.assertTrue(self.ss.is_legacy_virtual_domain("15.prowlarr.extend"))
        self.assertFalse(self.ss.is_virtual_domain("15.prowlarr.extend"))

    def test_payload_matches_jackett_bridge_shape(self):
        payload = self.ss.build_site_payload(
            {"id": "1", "name": "BeyondHD", "privacy": "public",
             "indexerUrls": ["https://beyond-hd.me/"]},
            plugin_name="ProwlarrExtend", name_prefix="PL·", priority=50, proxy=True,
            host="http://192.168.1.5:9696", api_key="test-secret",
        )
        self.assertEqual(payload["name"], "PL·BeyondHD")
        self.assertEqual(payload["domain"], "prowlarr-1.extend")
        self.assertEqual(payload["url"], "https://prowlarr-1.extend/")
        self.assertEqual(payload["public"], 1)
        self.assertEqual(payload["proxy"], 1)
        self.assertEqual(payload["pri"], 50)
        self.assertEqual(payload["timeout"], 5)
        self.assertEqual(payload["rss"],
                         "http://192.168.1.5:9696/api/v1/indexer/1/newznab?"
                         "apikey=test-secret&t=search&q=&cat=2000%2C3000%2C5000&limit=100")
        self.assertEqual(payload["note"]["managed_by"], "ProwlarrExtend")
        self.assertEqual(payload["note"]["managed_instance"], "ProwlarrExtend")
        self.assertEqual(payload["note"]["indexer_id"], "1")
        self.assertEqual(payload["note"]["tracker_url"], "https://beyond-hd.me/")
        self.assertNotIn("apikey", payload)
        self.assertNotIn("cookie", payload)

    def test_indexer_config_matches_bridge_shape(self):
        config = self.ss.build_indexer_config(
            {"id": "1", "name": "BeyondHD", "privacy": "public"},
            plugin_name="ProwlarrExtend", host="http://prowlarr", api_key="k",
        )
        self.assertEqual(config["domain"], "prowlarr-1.extend")
        self.assertEqual(config["url"], "http://prowlarr/api/v1/indexer/1/newznab")
        self.assertEqual(config["parser"], "ProwlarrExtend")
        self.assertEqual(config["plugin"], "ProwlarrExtend")
        self.assertEqual(config["search"], {})
        self.assertEqual(config["timeout"], 5)
        self.assertTrue(self.ss.indexer_config_matches(config, config))
        self.assertFalse(self.ss.indexer_config_matches({**config, "rss": "old"}, config))
        # 宿主会改写 id/name/url/domain，不能据此每轮重复注册
        host_merged = {**config, "id": 99, "name": "站点表里的名字",
                       "url": "https://prowlarr-1.extend/",
                       "domain": "https://prowlarr-1.extend/"}
        self.assertTrue(self.ss.indexer_config_matches(host_merged, config))

    def test_duplicate_domains_are_collapsed(self):
        payloads = self.ss.build_site_payloads([
            {"id": "1", "name": "A", "indexerUrls": ["https://same.site/"]},
            {"id": "2", "name": "B", "indexerUrls": ["https://same.site/"]},
            {"id": "1", "name": "A-dup"},
        ], plugin_name="ProwlarrExtend")
        self.assertEqual([item["domain"] for item in payloads],
                         ["prowlarr-1.extend", "prowlarr-2.extend"])

    def test_plan_skips_user_owned_site_and_only_removes_managed(self):
        managed = SimpleNamespace(id=9, domain="old.site", note={"managed_by": "ProwlarrExtend"})
        owned = SimpleNamespace(id=3, domain="beyond-hd.me", note=None)
        legacy = SimpleNamespace(id=4, domain="15.prowlarr.extend", note=None)
        desired = [
            {"name": "BeyondHD", "domain": "beyond-hd.me"},
            {"name": "New", "domain": "new.site"},
        ]
        plan = self.ss.plan_site_sync(
            [managed, owned, legacy], desired, plugin_name="ProwlarrExtend"
        )
        self.assertEqual([item["domain"] for item in plan["create"]], ["new.site"])
        self.assertEqual(plan["skipped"], ["beyond-hd.me"])
        self.assertEqual(plan["delete"], [9])
        self.assertEqual(plan["update"], [])

        plan_with_legacy = self.ss.plan_site_sync(
            [managed, owned, legacy], desired,
            plugin_name="ProwlarrExtend", cleanup_legacy=True,
        )
        self.assertEqual(set(plan_with_legacy["delete"]), {9, 4})
        no_cleanup = self.ss.plan_site_sync(
            [managed, owned, legacy], desired,
            plugin_name="ProwlarrExtend", cleanup=False,
        )
        self.assertEqual(no_cleanup["delete"], [])

    def test_plan_search_sites_removes_stale_and_avoids_duplicates(self):
        merged, changed = self.ss.plan_search_sites([1, 2, 9], [2, 3], [9])
        self.assertEqual(merged, [1, 2, 3])
        self.assertTrue(changed)
        unchanged, changed = self.ss.plan_search_sites([1, 2], [2], [])
        self.assertEqual(unchanged, [1, 2])
        self.assertFalse(changed)


class SiteSyncPluginTests(unittest.TestCase):
    """通过 SiteOper 替身验证「立即运行一次」完整链路。"""

    @classmethod
    def setUpClass(cls):
        imports = patch.dict(sys.modules, _import_stubs())
        imports.start()
        cls.addClassCleanup(imports.stop)
        spec = importlib.util.spec_from_file_location(
            "_prowlarrextend_sitesync_test",
            PLUGIN_PATH / "__init__.py",
            submodule_search_locations=[str(PLUGIN_PATH)],
        )
        cls.module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = cls.module
        spec.loader.exec_module(cls.module)

    def setUp(self):
        FakeSiteOper.rows = []
        FakeSiteOper.next_id = 1
        FakeSitesHelper.registered = {}
        self.calls = []
        self.responses = {"indexer": _Response(_indexers())}
        test = self

        class Session:
            def __init__(self):
                self.trust_env = True
                self.proxies = {}

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def get(self, url, **kwargs):
                path = url.split("/api/v1/", 1)[1]
                test.calls.append(path)
                return test.responses[path]

        session_patch = patch.object(requests, "Session", Session)
        session_patch.start()
        self.addCleanup(session_patch.stop)
        self.addCleanup(lambda: setattr(FakeSiteOper, "rows", []))

    def _plugin(self, **config):
        values = {
            "enabled": True, "host": "http://prowlarr", "api_key": "test-secret",
            "onlyonce": True,
        }
        values.update(config)
        plugin = self.module.ProwlarrExtend()
        plugin.init_plugin(values)
        self.addCleanup(plugin.stop_service)
        return plugin

    def test_onlyonce_adds_indexers_to_site_management(self):
        plugin = self._plugin()

        self.assertEqual([call for call in self.calls], ["indexer"])
        rows = FakeSiteOper.rows
        self.assertEqual(len(rows), 4)
        by_name = {row.name: row for row in rows}
        self.assertEqual(by_name["ProwlarrExtend-BeyondHD"].domain, "prowlarr-1.extend")
        self.assertEqual(by_name["ProwlarrExtend-BeyondHD"].url, "https://prowlarr-1.extend/")
        self.assertEqual(by_name["ProwlarrExtend-PassThePopcorn"].domain, "prowlarr-2.extend")
        self.assertEqual(by_name["ProwlarrExtend-NoUrlSite"].domain, "prowlarr-3.extend")
        self.assertEqual(by_name["ProwlarrExtend-DockerInternal"].domain, "prowlarr-7.extend")
        self.assertEqual(by_name["ProwlarrExtend-NoUrlSite"].public, 1)
        self.assertEqual(by_name["ProwlarrExtend-BeyondHD"].public, 0)
        self.assertTrue(all(row.note["managed_by"] == "ProwlarrExtend" for row in rows))
        self.assertTrue(all(row.note["managed_instance"] == "ProwlarrExtend" for row in rows))
        self.assertTrue(all(row.pri == 0 and row.timeout == 5 and row.is_active for row in rows))
        self.assertTrue(all("/api/v1/indexer/" in row.rss and "t=search" in row.rss
                           and "apikey=test-secret" in row.rss for row in rows))
        self.assertNotIn("Disabled", by_name)
        self.assertNotIn("Usenet", by_name)
        self.assertNotIn("NoSearch", by_name)

        # 虚拟索引器也注册到宿主 SitesHelper（与 JackettBridge 相同）
        self.assertEqual(len(FakeSitesHelper.registered), 4)
        self.assertIn("prowlarr-1.extend", FakeSitesHelper.registered)
        self.assertEqual(plugin._site_sync_status["indexers_registered"], 4)
        self.assertEqual(plugin._site_sync_status["indexer_configs"], 4)
        self.assertEqual(len(plugin.eventmanager.events), 1)
        self.assertEqual(plugin.eventmanager.events[0][0], _EventType.SiteUpdated)
        status = plugin._site_sync_status
        self.assertEqual((status["created"], status["updated"], status["removed"], status["total"]),
                         (4, 0, 0, 4))
        self.assertTrue(status["available"])
        self.assertIsNone(status["error"])
        self.assertFalse(plugin._config["onlyonce"])
        self.assertIn("site.updated", str(plugin.eventmanager.events[0][0]))

    def test_second_sync_is_incremental_and_idempotent(self):
        plugin = self._plugin()
        first_ids = [row.id for row in FakeSiteOper.rows]

        self.assertTrue(plugin.sync_indexers())
        self.assertEqual([row.id for row in FakeSiteOper.rows], first_ids)
        self.assertEqual(plugin._site_sync_status["created"], 0)
        self.assertEqual(plugin._site_sync_status["updated"], 0)
        self.assertEqual(len(plugin.eventmanager.events), 1)

        # Prowlarr 侧改名 + 新增一个索引器，旧索引器下线。
        changed = _indexers()
        changed[0]["name"] = "BeyondHD-New"
        changed.append({"id": 8, "name": "Fresh", "enable": True,
                        "supportsSearch": True, "protocol": "torrent",
                        "indexerUrls": ["https://fresh.site/"]})
        changed = [item for item in changed if item["id"] != 3]
        self.responses["indexer"] = _Response(changed)
        self.assertTrue(plugin.sync_indexers())

        rows = {row.name: row for row in FakeSiteOper.rows}
        self.assertIn("ProwlarrExtend-BeyondHD-New", rows)
        self.assertIn("ProwlarrExtend-Fresh", rows)
        self.assertNotIn("ProwlarrExtend-NoUrlSite", rows)
        self.assertEqual(rows["ProwlarrExtend-BeyondHD-New"].id, first_ids[0])
        status = plugin._site_sync_status
        self.assertEqual((status["created"], status["updated"], status["removed"], status["total"]),
                         (1, 1, 1, 4))

    def test_user_owned_site_with_same_domain_is_not_overwritten(self):
        FakeSiteOper.rows = [SimpleNamespace(
            id=100, name="我的虚拟站点", domain="prowlarr-1.extend",
            url="https://prowlarr-1.extend/", pri=1, public=0, proxy=0,
            render=0, timeout=15, is_active=True, note=None,
        )]
        FakeSiteOper.next_id = 101
        plugin = self._plugin()

        owned = next(row for row in FakeSiteOper.rows if row.id == 100)
        self.assertEqual(owned.name, "我的虚拟站点")
        self.assertEqual(owned.pri, 1)
        self.assertIsNone(owned.note)
        self.assertEqual(plugin._site_sync_status["skipped"], ["prowlarr-1.extend"])
        self.assertEqual(plugin._site_sync_status["created"], 3)
        self.assertEqual(plugin._site_sync_status["total"], 3)

    def test_failed_refresh_never_touches_sites(self):
        plugin = self._plugin()
        before = [(row.id, row.name, row.domain) for row in FakeSiteOper.rows]
        status_before = dict(plugin._site_sync_status)

        self.responses["indexer"] = _Response({"message": "down"}, 500)
        self.assertFalse(plugin.sync_indexers())

        self.assertEqual([(row.id, row.name, row.domain) for row in FakeSiteOper.rows], before)
        self.assertEqual(plugin._site_sync_status, status_before)

    def test_sync_sites_switch_off_and_cleanup_legacy(self):
        plugin = self._plugin(sync_sites=False)
        self.assertEqual(FakeSiteOper.rows, [])
        self.assertFalse(plugin._site_sync_status["enabled"])

        FakeSiteOper.rows = [SimpleNamespace(
            id=7, name="v2 残留", domain="15.prowlarr.extend", pri=1, note=None,
        )]
        plugin = self._plugin(cleanup_legacy_sites=True)
        self.assertNotIn(7, [row.id for row in FakeSiteOper.rows])
        self.assertEqual(plugin._site_sync_status["removed"], 1)

    def test_search_scope_sync_and_manual_api(self):
        plugin = self._plugin(sync_search_sites=True)
        plugin.systemconfig.values[_SystemConfigKey.IndexerSites] = [900, 901]
        result = plugin.api_sync()

        self.assertTrue(result["success"])
        key, value = plugin.systemconfig.sets[-1]
        self.assertEqual(key, _SystemConfigKey.IndexerSites)
        self.assertEqual(value[:2], [900, 901])
        managed = [row.id for row in FakeSiteOper.rows
                   if row.note["managed_by"] == "ProwlarrExtend"]
        self.assertEqual(value[2:], managed)
        self.assertEqual(len(value), len(set(value)))
        self.assertTrue(plugin._site_sync_status["search_sites_synced"])

        status = plugin.api_status()
        self.assertIn("site_sync", status)
        self.assertIn("prowlarr-1.extend", status["site_domains"])
        self.assertEqual(status["indexers"], 4)

    def test_site_oper_unavailable_degrades_gracefully(self):
        with patch.dict(sys.modules, {"app.db.oper.site": types.ModuleType("app.db.oper.site")}):
            plugin = self._plugin()
        self.assertEqual(FakeSiteOper.rows, [])
        self.assertFalse(plugin._site_sync_status["available"])
        self.assertIn("SiteOper", plugin._site_sync_status["error"])
        self.assertEqual(plugin.api_status()["indexers"], 4)


if __name__ == "__main__":
    unittest.main()
