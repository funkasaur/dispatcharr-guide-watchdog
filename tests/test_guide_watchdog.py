"""Guide Watchdog tests; no Django, Redis or Celery needed. Run: python3 -m unittest discover -s tests"""
from __future__ import annotations

import ast
import base64
import datetime
import hashlib
import importlib.util
import json
import logging
import os
import pathlib
import sys
import tempfile
import threading
import time
import types
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from urllib.parse import parse_qs
from unittest import mock

ROOT = pathlib.Path(__file__).resolve().parents[1]
NOTIFIER_SHA256 = "363646a70e7b36a58169d2b3a08d20b1950c65bf00479a0075b620d171e435c0"
DISPATCHARR_SOURCE = os.environ.get("DISPATCHARR_SOURCE")
if DISPATCHARR_SOURCE:
    from celery import Celery
    from celery.beat import ScheduleEntry, Scheduler
    from kombu.transport.memory import Channel as MemoryChannel
else:
    celery = types.ModuleType("celery")
    celery.shared_task = lambda *a, **k: (lambda f: f)
    sys.modules.setdefault("celery", celery)
PLUGIN_PATH = ROOT / "guide_watchdog" / "plugin.py"
spec = importlib.util.spec_from_file_location("_t_guide_watchdog", PLUGIN_PATH)
gw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gw)


def stub_m3u(test, accounts):
    module = types.ModuleType("apps.m3u.models")
    module.M3UAccount = mock.Mock()

    def eligible(**filters):
        query = mock.Mock()
        query.only.return_value = query
        query.order_by.return_value = sorted(
            (account for account in accounts if all(getattr(account, key) == value for key, value in filters.items())),
            key=lambda account: account.name,
        )
        return query

    module.M3UAccount.objects.filter.side_effect = eligible
    test.enterContext(mock.patch.dict(sys.modules, {module.__name__: module}))
    return module.M3UAccount


def stub_schedules(test):
    rows = {}
    config = types.SimpleNamespace(settings={}, enabled=True)
    configs = mock.Mock()
    configs.select_for_update.return_value = configs
    configs.filter.return_value.first.return_value = config

    tasks = mock.Mock()
    tasks.filter.side_effect = lambda name: types.SimpleNamespace(exists=lambda: name in rows)
    tasks.get_or_create.side_effect = lambda name, defaults: rows.setdefault(name, defaults)
    tasks.update_or_create.side_effect = lambda name, defaults: rows.update({name: defaults})
    intervals = types.SimpleNamespace(
        HOURS="hours", SECONDS="seconds",
        objects=types.SimpleNamespace(get_or_create=lambda **fields: (types.SimpleNamespace(**fields), True)),
    )
    test.enterContext(mock.patch.dict(sys.modules, {
        "apps.plugins.models": types.SimpleNamespace(PluginConfig=types.SimpleNamespace(objects=configs)),
        "django.db": types.SimpleNamespace(transaction=types.SimpleNamespace(atomic=nullcontext)),
        "django_celery_beat.models": types.SimpleNamespace(
            PeriodicTask=types.SimpleNamespace(objects=tasks), IntervalSchedule=intervals),
    }))
    return rows, config, tasks


class GuideWatchdogProblems(unittest.TestCase):
    now = "2026-11-03T10:00:00+00:00"
    settings = {"stale_hours": 36, "horizon_hours": 12, "coverage_drop_points": 15, "coverage_hours": 6}

    def src(self, **kw):
        s = {"id": 1, "name": "Guide", "type": "xmltv", "active": True, "status": "success", "reason": None,
             "updated": "2026-11-03T08:00:00+00:00", "hours_left": 40.0, "visible_channels_assigned": 900, "ignored": False}
        s.update(kw)
        return s

    def snap(self, sources, cov=60.0):
        return {"checked": self.now, "sources": sources, "coverage_pct": cov}

    def test_healthy(self):
        self.assertEqual(gw._problems(self.snap([self.src()]), self.settings, 60.0), {})

    def test_error_source(self):
        p = gw._problems(self.snap([self.src(status="error", reason=403)]), self.settings, None)
        self.assertIn("403", p["src1"])

    def test_disabled_source_still_used(self):
        p = gw._problems(self.snap([self.src(active=False, status="disabled", visible_channels_assigned=12)]), self.settings, None)
        self.assertIn("12 visible channels", p["src1"])

    def test_disabled_unused_source_is_quiet(self):
        p = gw._problems(self.snap([self.src(active=False, status="disabled", visible_channels_assigned=0)]), self.settings, None)
        self.assertEqual(p, {})

    def test_stale_and_running_dry(self):
        p = gw._problems(self.snap([self.src(updated="2026-11-01T08:00:00+00:00")]), self.settings, None)
        self.assertIn("no refresh for 50 h", p["src1"])
        p = gw._problems(self.snap([self.src(hours_left=5.0)]), self.settings, None)
        self.assertIn("run out in 5.0 h", p["src1"])

    def test_ignored_source(self):
        p = gw._problems(self.snap([self.src(status="error", ignored=True)]), self.settings, None)
        self.assertEqual(p, {})

    def test_coverage_drop(self):
        p = gw._problems(self.snap([self.src()], cov=40.0), self.settings, 60.0)
        self.assertIn("60.0% to 40.0%", p["coverage"])
        self.assertNotIn("coverage", gw._problems(self.snap([self.src()], cov=50.0), self.settings, 60.0))


class GuideWatchdogDebounce(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.state_path = pathlib.Path(tmp) / "state.json"
        self.enterContext(mock.patch.object(gw, "_data_dir", return_value=tmp))
        stub_schedules(self)
        stub_m3u(self, [])
        self.sent = []
        self.enterContext(mock.patch.object(gw, "_notify", side_effect=lambda settings, subject, text: self.sent.append(subject) or []))
        self.enterContext(mock.patch.object(gw, "_system_event"))

    def check(self, cov):
        src = {"id": 1, "name": "S", "type": "xmltv", "active": True, "status": "success", "reason": None,
               "updated": "2026-11-03T08:00:00+00:00", "hours_left": 100.0, "visible_channels_assigned": 900, "ignored": False}
        snapshot = {"checked": "2026-11-03T10:00:00+00:00", "sources": [src], "visible_channels": 1000,
                    "channels_with_epg": 900, "covered": int(9 * cov), "coverage_pct": cov}
        with mock.patch.object(gw, "_collect", return_value=snapshot):
            return gw._do_check({"coverage_drop_points": 15}, "test")

    def test_one_dip_is_quiet_two_alert(self):
        self.check(80.0)
        self.check(20.0)
        self.assertEqual(self.sent, [])
        self.check(80.0)
        self.assertEqual(self.sent, [])
        self.check(20.0)
        self.check(20.0)
        self.assertEqual(len(self.sent), 1)
        self.check(80.0)
        self.assertEqual(len(self.sent), 2)  # cleared

    def test_old_basis_coverage_problem_dropped_quietly(self):
        gw._save_json(str(self.state_path), {"problems": {"coverage": "Guide coverage fell from 62% to 6%"}, "coverage_baseline": 62.1})
        self.check(76.0)
        self.assertEqual(self.sent, [])
        self.assertEqual(gw._load_json(self.state_path, {})["coverage_baseline"], 76.0)


class PluginStorage(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.data_dir = self.root / "plugin-data"
        stub_schedules(self)
        stub_m3u(self, [])

    def test_action_reads_context_data_dir(self):
        self.data_dir.mkdir()
        (self.data_dir / "state.json").write_text(
            '{"last": {"checked": "2026-11-21T12:00:00", "sources": [], "coverage_pct": 80, "covered": 8}}')
        result = gw.Plugin().run("report", {}, {"data_dir": str(self.data_dir)})
        self.assertIn("Checked 2026-11-21T12:00", result["message"])
        self.assertEqual(gw.Plugin.version, "1.3.0")
        self.assertNotIn("filesystem_write", gw.Plugin.capabilities)

    def test_scheduled_path_uses_plugin_manager(self):
        loader = types.ModuleType("apps.plugins.loader")
        loader.PluginManager = mock.Mock()
        manager = loader.PluginManager.get.return_value
        manager.get_plugin.return_value = types.SimpleNamespace(data_dir=str(self.data_dir))
        with mock.patch.dict(sys.modules, {"apps.plugins.loader": loader}), \
             mock.patch.object(gw, "_settings_from_db", return_value=({}, True)):
            snapshot = {"checked": "2026-11-21T12:00:00+00:00", "sources": [],
                        "coverage_pct": 100, "covered": 1, "channels_with_epg": 1}
            with mock.patch.object(gw, "_collect", return_value=snapshot):
                context = {"data_dir": self.data_dir}
                self.assertIn("No EPG check", gw.Plugin().run("report", {}, context)["message"])
                self.assertIn("No problems", gw.Plugin().run("check_now", {}, context)["message"])
                self.assertTrue((self.data_dir / ".state.lock").is_file())
                self.assertIn("No problems", gw.scheduled_check())
        self.assertEqual(json.loads((self.data_dir / "state.json").read_text())["last_trigger"], "schedule")
        manager.get_plugin.assert_called_once_with(gw.PLUGIN_KEY)
        self.assertTrue((self.data_dir / "state.json").is_file())

    def test_fallback_uses_plugin_key_or_managed_slug(self):
        loader = types.ModuleType("apps.plugins.loader")
        loader.PluginManager = mock.Mock()
        loader.PluginManager.get.side_effect = RuntimeError("registry unavailable")
        models = types.ModuleType("apps.plugins.models")
        models.PluginConfig = mock.Mock()
        first = models.PluginConfig.objects.filter.return_value.first
        first.side_effect = [None, types.SimpleNamespace(slug="guide-watchdog")]
        with mock.patch.dict(sys.modules, {"apps.plugins.loader": loader, "apps.plugins.models": models}), \
             mock.patch.object(gw, "__file__", str(self.root / gw.PLUGIN_KEY / "plugin.py")):
            self.assertEqual(gw._data_dir(), str(self.root / "_data" / gw.PLUGIN_KEY))
            self.assertEqual(gw._data_dir(), str(self.root / "_data" / "guide-watchdog"))



class GuideWatchdogRefresh(unittest.TestCase):
    def setUp(self):
        self.data_dir = self.enterContext(tempfile.TemporaryDirectory())
        self.state_path = pathlib.Path(self.data_dir) / "state.json"
        self.enterContext(mock.patch.object(gw, "_data_dir", return_value=self.data_dir))
        self.now = datetime.datetime(2026, 11, 3, 10, tzinfo=datetime.timezone.utc)
        self.enterContext(mock.patch.object(gw, "_now", side_effect=lambda: self.now))
        self.accounts = []
        self.account = self.add_account(1)
        self.m3u_model = stub_m3u(self, self.accounts)
        self.events = []
        self.event_id = 0
        self.core_models = types.ModuleType("core.models")
        self.enterContext(mock.patch.dict(sys.modules, {"core.models": self.core_models}))
        self.collect_epg = gw._collect
        self.epg = self.enterContext(mock.patch.object(gw, "_collect", side_effect=self.snapshot))
        self.notify = gw._notify
        self.sent = self.enterContext(mock.patch.object(gw, "_notify", return_value=[]))
        self.enterContext(mock.patch.object(gw, "_system_event"))
        self.cov = 80
        self.settings = {"server_label": "Example"}
        self.schedules, self.config, self.schedule_tasks = stub_schedules(self)
        self.config.settings = self.settings
        self.plugin = gw.Plugin()

    def add_account(self, account_id, **fields):
        account = types.SimpleNamespace(id=account_id, name=f"Playlist {account_id}", last_message="",
                                        status="success", locked=False, is_active=True, refresh_interval=0,
                                        created_at=self.now - datetime.timedelta(hours=12), updated_at=self.now)
        vars(account).update(fields)
        self.accounts.append(account)
        return account

    def snapshot(self, settings):
        return {"checked": self.now.isoformat(), "sources": [], "visible_channels": 10,
                "channels_with_epg": 10, "covered": self.cov // 10, "coverage_pct": self.cov}

    def run_action(self, action, params=None):
        return self.plugin.run(action, params or {}, {"settings": self.settings, "data_dir": self.data_dir})

    def refresh_event(self, name="Playlist 1"):
        return self.run_action("on_m3u_event", {"event": "m3u_refresh", "payload": {"account_name": name}})

    def create(self, *, event_type, details, **fields):
        self.event_id += 1
        self.events.append((self.event_id, self.now, event_type, details))

    def record_failure(self, message="connection refused"):
        self.now += datetime.timedelta(seconds=1)
        self.account.status = "error"
        self.account.last_message = message
        self.create(event_type="m3u_error", details={"account_name": self.account.name, "message": message})

    def scheduled(self):
        with mock.patch.object(gw, "_settings_from_db", return_value=(self.settings, True)):
            return gw.scheduled_check()

    def poll(self):
        return gw.scheduled_refresh_check()

    def state(self):
        return json.loads(self.state_path.read_text())

    def test_single_dead_url_failure_warns_at_ten_minutes_then_clears_once(self):
        guide, = self.stub_epg_models("")
        guide.status = "success"
        self.account.updated_at = None
        self.record_failure("HTTP 403: https://example.invalid/player_api.php?password=FakeCredential")
        started = self.now
        for minutes in (0, 5, 9):
            self.now = started + datetime.timedelta(minutes=minutes)
            self.poll()
            self.sent.assert_not_called()
        for action in ("report", "status"):
            self.assertIn("refresh failing since 2026-11-03T10:00 UTC", self.run_action(action)["message"])
        self.now = started + datetime.timedelta(minutes=10)
        self.poll()
        self.poll()
        self.assertEqual(self.sent.call_count, 1)
        self.assertIn("Playlist 1: refresh failing for 10 min (HTTP 403)", self.sent.call_args.args[2])
        self.assertNotIn("FakeCredential", self.sent.call_args.args[2])
        self.assertNotIn("FakeCredential", self.state_path.read_text())
        self.now += datetime.timedelta(minutes=1)
        self.poll()
        self.assertEqual(self.sent.call_count, 1)
        self.now += datetime.timedelta(seconds=1)
        self.account.status = "success"
        self.account.updated_at = self.now
        self.poll()
        self.assertIn("cleared: Playlist 1", self.sent.call_args.args[2])
        self.assertEqual(self.refresh_event()["status"], "ok")
        self.assertIsNone(self.state()["m3u"]["m3u1"]["error_since"])
        self.assertEqual(self.sent.call_count, 2)

    def test_retry_keeps_error_since_through_fetching_and_parsing(self):
        self.record_failure()
        self.scheduled()
        started = self.now.isoformat()
        self.now += datetime.timedelta(minutes=5)
        for status in ("fetching", "parsing"):
            self.account.status = status
            self.scheduled()
            self.assertEqual(self.state()["m3u"]["m3u1"]["error_since"], started)
        self.record_failure()
        self.assertIn("No problems", self.scheduled())
        self.assertEqual(self.state()["m3u"]["m3u1"]["error_since"], started)
        self.now += datetime.timedelta(minutes=5)
        self.assertIn("refresh failing for 10 min", self.scheduled())
        self.account.status = "fetching"
        self.scheduled()
        self.sent.assert_called_once()

    def test_error_survives_event_history_pruning(self):
        guide, = self.stub_epg_models("")
        guide.status = "success"
        self.record_failure()
        self.poll()
        self.events.clear()
        self.now += datetime.timedelta(minutes=10)
        self.poll()
        self.sent.assert_called_once()
        self.assertIn("refresh failing for 10 min", self.sent.call_args.args[2])

    def test_previous_m3u_state_uses_error_checked_or_starts_fresh(self):
        self.account.status = "error"
        for error_checked in (None, (self.now - datetime.timedelta(minutes=10)).isoformat()):
            with self.subTest(error_checked=error_checked):
                self.state_path.write_text(json.dumps({
                    "safe_alert_text": True, "problems": {},
                    "m3u": {"m3u1": {"name": self.account.name, "status": "error",
                                     "updated": self.account.updated_at.isoformat(), "reason": "unknown",
                                     "failures": 2, "error_checked": error_checked}},
                }))
                self.assertIn("error", self.run_action("report")["message"])
                self.sent.reset_mock()
                result = self.run_action("check_now")
                self.assertEqual(result["status"], "warning" if error_checked else "ok")
                observation = self.state()["m3u"]["m3u1"]
                self.assertEqual(observation["error_since"], error_checked or self.now.isoformat())
                self.assertNotIn("failures", observation)
                self.assertNotIn("error_checked", observation)
                self.assertEqual(self.sent.call_count, int(bool(error_checked)))

    def test_success_timestamp_clears_even_if_refresh_event_is_lost(self):
        self.record_failure()
        self.scheduled()
        self.now += datetime.timedelta(minutes=10)
        self.scheduled()
        self.now += datetime.timedelta(minutes=5)
        self.account.status = "success"
        self.account.updated_at = self.now
        self.run_action("check_now")
        self.run_action("check_now")
        self.assertEqual(self.state()["m3u"]["m3u1"]["updated"], self.now.isoformat())
        self.assertIsNone(self.state()["m3u"]["m3u1"]["error_since"])
        self.assertEqual(self.sent.call_count, 2)
        self.assertIn("cleared: Playlist 1", self.sent.call_args.args[2])

    def test_success_between_checks_restarts_timer_even_if_account_is_already_in_error(self):
        self.record_failure()
        self.scheduled()
        self.now += datetime.timedelta(minutes=10)
        self.scheduled()
        self.now += datetime.timedelta(seconds=1)
        self.account.updated_at = self.now
        self.record_failure()
        self.assertIn("No problems", self.scheduled())
        self.assertEqual(self.state()["m3u"]["m3u1"]["error_since"], self.now.isoformat())
        self.assertEqual(self.sent.call_count, 2)
        self.assertIn("cleared: Playlist 1", self.sent.call_args.args[2])

    def test_ineligible_and_unknown_accounts_are_ignored(self):
        self.add_account(2, locked=True, status="error")
        self.add_account(3, is_active=False, status="error")
        self.add_account(4, status="error")
        self.settings["ignore_m3u_accounts"] = " playlist 4 "
        for name in ("Playlist 2", "Playlist 3", "Playlist 4", "Missing"):
            self.assertIn("ignored", self.refresh_event(name)["message"])
        self.epg.assert_not_called()
        self.assertFalse(self.state_path.exists())
        self.run_action("check_now")
        self.assertEqual(set(self.state()["m3u"]), {"m3u1"})
        self.sent.assert_not_called()

    def test_stale_uses_auto_or_explicit_hours_and_creation_fallback(self):
        old = self.now - datetime.timedelta(hours=5)
        self.account.updated_at = old
        self.account.refresh_interval = 2
        self.account.status = "fetching"
        self.add_account(2, updated_at=old, refresh_interval=0)
        self.add_account(3, updated_at=None, refresh_interval=3)
        self.add_account(4, updated_at=old, refresh_interval=3)
        result = self.run_action("check_now")
        self.assertIn("Playlist 1: no successful refresh for 5 h", result["message"])
        self.assertIn("Playlist 3: no successful refresh for 12 h", result["message"])
        self.assertEqual(set(self.state()["problems"]), {"m3u1", "m3u3"})
        self.settings["m3u_stale_hours"] = 4
        self.run_action("check_now")
        self.assertEqual(set(self.state()["problems"]), {"m3u1", "m3u2", "m3u3", "m3u4"})

    def test_deleted_disabled_ignored_and_m3u_off_remove_state_quietly(self):
        victims = [self.account, self.add_account(2), self.add_account(3), self.add_account(4)]
        self.settings["m3u_error_minutes"] = 0
        self.now += datetime.timedelta(seconds=1)
        for account in victims:
            account.status = "error"
            self.create(event_type="m3u_error", details={"account_name": account.name})
        self.scheduled()
        self.sent.assert_not_called()
        self.now += datetime.timedelta(minutes=1)
        self.scheduled()
        self.sent.assert_called_once()
        self.accounts.remove(victims[0])
        victims[1].is_active = False
        self.settings["ignore_m3u_accounts"] = victims[2].name
        self.run_action("check_now")
        self.assertEqual(set(self.state()["m3u"]), {"m3u4"})
        self.assertEqual(set(self.state()["problems"]), {"m3u4"})
        self.settings["m3u_enabled"] = False
        self.run_action("check_now")
        self.assertEqual(self.state()["m3u"], {})
        self.assertEqual(self.state()["problems"], {})
        self.sent.assert_called_once()

    def test_m3u_events_leave_epg_state_and_debounce_unchanged(self):
        self.run_action("check_now")
        self.cov = 20
        self.run_action("check_now")
        before = self.state()
        self.account.status = "error"
        self.refresh_event()
        after = self.state()
        for key in ("last", "last_trigger", "coverage_baseline", "coverage_low", "problems"):
            self.assertEqual(before[key], after[key])
        self.assertEqual(self.epg.call_count, 2)
        self.sent.assert_not_called()
        self.run_action("check_now")
        self.sent.assert_called_once()
        self.assertIn("Guide coverage fell", self.sent.call_args.args[2])
        coverage_problem = self.state()["problems"]["coverage"]
        self.cov = 80
        self.record_failure()
        guide, = self.stub_epg_models("")
        guide.status = "success"
        with mock.patch.object(gw, "_settings_from_db", return_value=(self.settings, True)):
            gw.scheduled_refresh_check()
            self.now += datetime.timedelta(minutes=10)
            gw.scheduled_refresh_check()
        self.assertEqual(self.state()["problems"]["coverage"], coverage_problem)
        self.assertIn("Still open:", self.sent.call_args.args[2])

    def test_epg_event_reads_source_name_from_dispatcharr_envelope(self):
        self.run_action("on_epg_event", {"event": "epg_refresh", "payload": {"source_name": "Guide"}})
        self.assertEqual(self.state()["last_trigger"], "epg event Guide")

    def test_two_writers_serialize_and_delivery_runs_after_save(self):
        self.record_failure()
        first_at_save = threading.Event()
        second_at_lock = threading.Event()
        release_first = threading.Event()
        save = gw._save_json
        flock = gw.fcntl.flock

        def pause_first(path, data):
            if not first_at_save.is_set():
                first_at_save.set()
                if not release_first.wait(5):
                    raise RuntimeError("First writer timed out waiting to save")
            save(path, data)

        def observe_lock(lock, operation):
            if first_at_save.is_set() and pathlib.Path(lock.name).name == ".state.lock":
                second_at_lock.set()
            return flock(lock, operation)

        def verify_delivery(settings, subject, text):
            with open(pathlib.Path(self.data_dir) / ".state.lock", "a") as lock:
                flock(lock, gw.fcntl.LOCK_EX | gw.fcntl.LOCK_NB)
                self.assertIn("m3u1", self.state()["problems"])
            return []

        self.sent.side_effect = verify_delivery
        with (mock.patch.object(gw, "_save_json", side_effect=pause_first),
              mock.patch.object(gw.fcntl, "flock", side_effect=observe_lock),
              ThreadPoolExecutor(max_workers=2) as workers):
            try:
                first = workers.submit(self.scheduled)
                self.assertTrue(first_at_save.wait(5))
                self.now += datetime.timedelta(minutes=10)
                second = workers.submit(self.scheduled)
                self.assertTrue(second_at_lock.wait(5))
                self.assertFalse(second.done())
                self.assertFalse(self.state_path.exists())
            finally:
                release_first.set()
            self.assertIn("No problems", first.result(timeout=5))
            self.assertIn("refresh failing for 10 min", second.result(timeout=5))
        started = self.now - datetime.timedelta(minutes=10)
        self.assertEqual(self.state()["m3u"]["m3u1"]["error_since"], started.isoformat())
        self.sent.assert_called_once()

    def test_allowlisted_reasons(self):
        for raw, expected in (
            ("HTTP Error 403: FakeSecret", "HTTP 403"),
            ("502 Server Error for url: FakeSecret", "HTTP 502"),
            ("The request timed out", "timed out"),
            ("Connection refused", "connection refused"),
            ("Connection failed", "connection failed"),
            ("Temporary failure in name resolution", "DNS lookup failed"),
            ("SSLError: FakeSecret", "SSL error"),
            ("No streams returned", "no streams returned"),
            ("Authentication failed", "authentication failed"),
            ("Invalid response", "invalid response"),
            ("Account has expired", "account expired"),
            ("Account is disabled", "account disabled"),
            ("HTTP 4030: FakeSecret", "refresh error (see Dispatcharr)"),
            ("Unexpected error: FakeSecret", "refresh error (see Dispatcharr)"),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(gw._reason_text(gw._refresh_reason(raw)), expected)

    def test_safe_alerts_and_legacy_report_upgrade(self):
        secret = "FakeCredential"
        legacy = self.snapshot(self.settings)
        legacy["sources"] = [
            {"id": 1, "name": "Guide", "type": "xmltv", "active": True, "status": "error",
             "message": f"Exception with {secret}", "updated": self.now.isoformat(),
             "hours_left": 72, "visible_channels_assigned": 10, "ignored": False},
        ]
        self.state_path.write_text(json.dumps({
            "last": legacy, "coverage_basis": gw.COVERAGE_BASIS, "coverage_baseline": 80,
            "problems": {"src1": f"Guide: failed with {secret}"},
        }))
        for action in ("report", "status"):
            result = self.run_action(action)
            self.assertIn("Guide", result["message"])
            self.assertNotIn(secret, json.dumps(result))
        self.assertNotIn("message", self.run_action("report")["snapshot"]["sources"][0])

        models = self.stub_epg_models(f"HTTP Error 403: https://example.com/player_api.php?password={secret}")
        with mock.patch.object(gw, "_collect", wraps=self.collect_epg):
            self.assertEqual(self.run_action("check_now")["status"], "warning")
            self.sent.assert_not_called()
            self.record_failure(f'{{"credential":"{secret}"}}')
            self.run_action("check_now")
            self.now += datetime.timedelta(minutes=10)
            self.record_failure(f"<html>Invalid response: {secret}</html>")
            self.assertEqual(self.run_action("check_now")["status"], "warning")
            text = self.sent.call_args.args[2]
            self.assertIn("Playlist 1: refresh failing for 10 min (invalid response)", text)
            self.assertIn("Still open:\n• Guide: HTTP 403", text)

            models[0].status = "success"
            self.run_action("check_now")
            self.assertIn("cleared: Guide: HTTP 403", self.sent.call_args.args[2])
            models[0].status = "error"
            models[0].last_message = f"EPG exception: {secret}"
            self.run_action("check_now")
            self.assertIn("Guide: refresh error (see Dispatcharr)", self.sent.call_args.args[2])
            for entry in [self.state(), self.run_action("report"), self.run_action("status"),
                          [call.args[2] for call in self.sent.call_args_list]]:
                self.assertNotIn(secret, json.dumps(entry))
            self.assertEqual([source["name"] for source in self.state()["last"]["sources"]], ["Guide"])

    def test_legacy_clear_uses_rebuilt_text_after_upgrade(self):
        legacy = self.snapshot(self.settings)
        legacy["sources"] = [{
            "id": 1, "name": "Guide", "active": True, "status": "error", "ignored": False,
            "message": "HTTP 401: https://example.com/player_api.php?password=FakeCredential",
            "hours_left": 72, "updated": self.now.isoformat(), "visible_channels_assigned": 10,
        }]
        self.state_path.write_text(json.dumps({
            "last": legacy, "coverage_basis": gw.COVERAGE_BASIS, "coverage_baseline": 80,
            "problems": {"src1": "Guide: refresh error: FakeCredential"},
        }))
        self.run_action("check_now")
        self.sent.assert_called_once()
        self.assertIn("cleared: Guide: HTTP 401", self.sent.call_args.args[2])
        self.assertNotIn("FakeCredential", self.sent.call_args.args[2])
        self.assertNotIn("FakeCredential", self.state_path.read_text())

    def test_upgrade_provisions_only_missing_poll_and_keeps_open_problem(self):
        guide, = self.stub_epg_models("HTTP 403")
        self.epg.side_effect = self.collect_epg
        legacy = self.snapshot(self.settings)
        legacy["sources"] = [
            {"id": guide.id, "name": guide.name, "active": True, "status": "error", "ignored": False,
             "message": "HTTP 403", "updated": self.now.isoformat(), "visible_channels_assigned": 1,
             "hours_left": 72},
        ]
        guide_schedule = {"task": gw.TASK_NAME, "interval": types.SimpleNamespace(every=3, period="hours")}
        self.settings["check_interval_hours"] = 7
        for first_check in (lambda: self.run_action("check_now"), self.scheduled, self.poll):
            with self.subTest(first_check=first_check):
                self.schedule_tasks.reset_mock()
                self.schedules.clear()
                self.schedules["Guide Watchdog check"] = guide_schedule
                self.state_path.write_text(json.dumps({
                    "last": legacy, "coverage_basis": gw.COVERAGE_BASIS, "coverage_baseline": 80,
                    "problems": {"src1": "Guide: HTTP 403"},
                }))
                first_check()
                self.run_action("check_now")
                self.scheduled()
                self.poll()
                self.assertEqual(set(self.schedules), {"Guide Watchdog check", "Guide Watchdog refresh health"})
                self.assertIs(self.schedules["Guide Watchdog check"], guide_schedule)
                refresh = self.schedules["Guide Watchdog refresh health"]
                self.assertEqual((refresh["task"], refresh["interval"].every, refresh["interval"].period),
                                 (gw.REFRESH_TASK_NAME, 30, "seconds"))
                self.schedule_tasks.get_or_create.assert_called_once()
                self.schedule_tasks.update_or_create.assert_not_called()
                self.sent.assert_not_called()
                self.assertEqual(self.state()["problems"], {"src1": "Guide: HTTP 403"})

    def test_schedule_setup_failure_does_not_stop_checks(self):
        working_filter = self.schedule_tasks.filter.side_effect
        self.schedule_tasks.filter.side_effect = RuntimeError("scheduler table unavailable")
        self.record_failure()
        with self.assertLogs("plugins.guide_watchdog", "ERROR"):
            self.scheduled()
        self.now += datetime.timedelta(minutes=10)
        with self.assertLogs("plugins.guide_watchdog", "ERROR"):
            self.run_action("check_now")
        self.sent.assert_called_once()
        self.assertIn("Playlist 1: refresh failing for 10 min", self.sent.call_args.args[2])
        self.schedule_tasks.filter.side_effect = working_filter
        self.scheduled()
        self.assertIn("Guide Watchdog refresh health", self.schedules)

    def test_disabled_plugin_does_not_create_schedules(self):
        self.config.enabled = False
        self.assertEqual(gw.scheduled_check(), "disabled")
        self.poll()
        self.assertEqual(self.run_action("apply_schedule")["status"], "error")
        self.assertEqual(self.schedules, {})
        self.assertFalse(self.state_path.exists())

    def test_real_problem_alert_reaches_all_configured_urls(self):
        self.settings["notify_urls"] = "jsons://example.com/first jsons://example.net/second"
        with mock.patch.object(gw, "_notify", wraps=self.notify), mock.patch.object(gw, "urlopen") as http:
            self.record_failure()
            self.scheduled()
            http.assert_not_called()
            self.now += datetime.timedelta(minutes=10)
            self.scheduled()
            requests = [call.args[0] for call in http.call_args_list]
            self.assertEqual([request.full_url for request in requests],
                             ["https://example.com/first", "https://example.net/second"])
            for request in requests:
                self.assertIn("Playlist 1: refresh failing for 10 min", json.loads(request.data)["body"])

    def stub_epg_models(self, message):
        channels = types.ModuleType("apps.channels.models")
        channels.Channel = mock.Mock()
        channels.Stream = mock.Mock()
        channels.ChannelProfileMembership = mock.Mock()
        channels.ChannelProfileMembership.objects.filter.return_value.values_list.return_value = [1]
        assigned = channels.Channel.objects.filter.return_value
        assigned.values_list.return_value.annotate.return_value = [(1, 1)]
        assigned.count.return_value = 1
        assigned.filter.return_value.distinct.return_value.count.return_value = 1
        epg = types.ModuleType("apps.epg.models")
        epg.ProgramData = mock.Mock()
        epg.ProgramData.objects.values_list.return_value.annotate.return_value = [(1, self.now + datetime.timedelta(days=3))]
        epg.EPGSource = mock.Mock()
        sources = [
            types.SimpleNamespace(id=2, name="Dummy", source_type="dummy"),
            types.SimpleNamespace(id=1, name="Guide", source_type="xmltv", is_active=True,
                                  status="error", last_message=message, updated_at=self.now),
        ]
        epg.EPGSource.objects.all.return_value.order_by.return_value = sources
        epg.EPGSource.objects.filter.return_value.exclude.return_value.values_list.side_effect = (
            lambda *fields: [(source.id, source.name, source.status) for source in sources if source.source_type != "dummy"]
        )
        django_models = types.ModuleType("django.db.models")
        django_models.Count = django_models.Max = mock.Mock()
        self.enterContext(mock.patch.dict(sys.modules, {mod.__name__: mod for mod in (channels, epg, django_models)}))
        return sources[1:]

    @unittest.skipUnless(DISPATCHARR_SOURCE, "set DISPATCHARR_SOURCE and install Celery 5.7.0 for the core replay")
    def test_dispatcharr_broker_replay(self):
        root = pathlib.Path(DISPATCHARR_SOURCE)

        # Keep the real core producers, registry matching, dispatcher and Celery
        # task. Supply stand-ins for the surrounding Django and Redis services.
        def source(path):
            return ast.parse((root / path).read_text(), filename=str(root / path))

        def load_functions(path, names, namespace):
            definitions = [node for node in ast.walk(source(path))
                           if isinstance(node, ast.FunctionDef) and node.name in names]
            self.assertEqual({node.name for node in definitions}, set(names))
            exec(compile(ast.Module(body=definitions, type_ignores=[]), str(root / path), "exec"), namespace)

        def module(name, **values):
            mod = types.ModuleType(name)
            mod.__package__ = name.rpartition(".")[0]
            vars(mod).update(values)
            self.enterContext(mock.patch.dict(sys.modules, {name: mod}))
            return mod

        app = self.enterContext(Celery("guide-watchdog-replay", broker="memory://"))
        published = self.enterContext(mock.patch.object(MemoryChannel, "_put"))
        logs = self.enterContext(self.assertLogs(level="INFO"))
        module("django.db", close_old_connections=lambda: None,
               transaction=types.SimpleNamespace(atomic=nullcontext))
        module("apps.channels.models", Channel=None, Stream=None)
        self.core_models.StreamProfile = None
        self.core_models.CoreSettings = types.SimpleNamespace(get_system_settings=lambda: {})
        self.core_models.SystemEvent = types.SimpleNamespace(objects=types.SimpleNamespace(
            create=self.create, count=lambda: len(self.events),
        ))
        core = module("core.utils", logger=logging.getLogger("core.utils"),
                      RedisClient=None, _should_use_sync_websocket_send=lambda: True,
                      _is_gevent_monkey_patched=lambda: False)
        load_functions("core/utils.py",
                       ("log_system_event", "_dispatch_system_event_integrations", "dispatch_event_system"), vars(core))
        history = module("apps.plugins.task_history", time=time, _client=lambda: None)
        load_functions("apps/plugins/task_history.py", ("record_task_started", "_write", "_now_ms"), vars(history))

        registry = types.SimpleNamespace(
            _lock=threading.Lock(), _registry={gw.PLUGIN_KEY: self.plugin},
            discover_plugins=lambda **kwargs: None, get_plugin=lambda key: self.plugin,
        )
        loader = module("apps.plugins.loader", PluginManager=types.SimpleNamespace(get=lambda: registry))
        load_functions("apps/plugins/loader.py", ("iter_actions_for_event",), vars(loader))
        registry.iter_actions_for_event = types.MethodType(loader.iter_actions_for_event, registry)
        class EmptyQuery(list):
            def select_related(self, *args):
                return self

            def count(self):
                return len(self)

        connect = module(
            "apps.connect.utils", logger=logging.getLogger("apps.connect.utils"), PluginManager=loader.PluginManager,
            SUPPORTED_EVENTS={"m3u_error", "epg_error", "m3u_refresh", "epg_refresh"},
            EventSubscription=types.SimpleNamespace(objects=types.SimpleNamespace(filter=lambda **kwargs: EmptyQuery())),
        )
        load_functions("apps/connect/utils.py", ("trigger_event",), vars(connect))
        config_query = types.SimpleNamespace(values_list=lambda *args, **kwargs: [gw.PLUGIN_KEY],
                                             first=lambda: types.SimpleNamespace(settings=self.settings, enabled=True))
        configs = types.SimpleNamespace(filter=lambda **kwargs: config_query)
        configs.select_for_update = lambda: configs
        module("apps.plugins.models", PluginConfig=types.SimpleNamespace(objects=configs))
        tasks_spec = importlib.util.spec_from_file_location("apps.plugins.tasks", root / "apps/plugins/tasks.py")
        tasks = module(tasks_spec.name)
        tasks_spec.loader.exec_module(tasks)

        def update_account(**values):
            vars(self.account).update(values)

        producers = {"_release_task_db_connection": lambda: None, "log_system_event": core.log_system_event,
                     "send_m3u_update": lambda *args, **kwargs: None, "send_epg_update": lambda *args, **kwargs: None,
                     "logger": logging.getLogger("dispatcharr.replay"), "M3UAccount": self.m3u_model}
        filter_m3u = self.m3u_model.objects.filter.side_effect
        self.m3u_model.objects.filter.side_effect = (
            lambda **fields: types.SimpleNamespace(update=update_account) if "id" in fields else filter_m3u(**fields)
        )
        load_functions("apps/m3u/tasks.py", ("_set_m3u_account_status",), producers)
        load_functions("apps/epg/tasks.py", ("_set_epg_source_status",), producers)
        guide, = self.stub_epg_models("")
        guide.status = "success"
        producers["EPGSource"] = sys.modules["apps.epg.models"].EPGSource
        producers["EPGSource"].objects.filter.return_value.update.side_effect = lambda **values: vars(guide).update(values)
        self.epg.side_effect = self.collect_epg

        # Feed the installed schedule into Celery beat and run the serialized
        # task using the same task registry a worker uses.
        self.assertEqual(self.run_action("apply_schedule")["status"], "ok")
        self.assertEqual(self.schedules["Guide Watchdog check"]["interval"].every, 3)
        refresh = self.schedules["Guide Watchdog refresh health"]
        self.assertEqual((refresh["interval"].every, refresh["interval"].period), (30, "seconds"))
        beat = Scheduler(app=app, lazy=True)
        entry = ScheduleEntry(name="refresh health", task=refresh["task"], app=app,
                              schedule=datetime.timedelta(seconds=refresh["interval"].every),
                              options={"queue": refresh["queue"], "expires": refresh["expire_seconds"]})

        def emit_success(path, event, **values):
            calls = [node for node in ast.walk(source(path)) if isinstance(node, ast.Call)
                     and isinstance(node.func, ast.Name) and node.func.id == "log_system_event"
                     and any(kw.arg == "event_type" and isinstance(kw.value, ast.Constant)
                             and kw.value.value == event for kw in node.keywords)]
            for call in calls:
                eval(compile(ast.Expression(call), str(root / path), "eval"),
                     {"log_system_event": core.log_system_event, **values})
            return len(calls)

        def emit_m3u_success():
            self.assertEqual(emit_success("apps/m3u/tasks.py", "m3u_refresh", account=self.account, elapsed_time=1,
                                          streams_created=1, streams_updated=0, streams_stale=0, streams_deleted=0,
                                          streams_processed=1), 1)

        def task_message(index, expected_queue="plugins"):
            queue, message = published.call_args_list[index].args
            self.assertEqual(queue, expected_queue)
            body = base64.b64decode(message["body"]).decode()
            for credential in ("FakeReplayUser", "FakeReplayPassword", "player_api.php"):
                self.assertFalse(credential in body, "Raw XC error in task body")
                self.assertFalse(credential in message["headers"]["argsrepr"], "Raw XC error in argsrepr")
                self.assertFalse(credential in message["headers"]["kwargsrepr"], "Raw XC error in kwargsrepr")
            return message["headers"]["task"], json.loads(body)

        def task_args(index):
            return task_message(index)[1][0]

        def poll():
            index = published.call_count
            self.now += datetime.timedelta(seconds=gw.REFRESH_CHECK_SECONDS)
            beat.apply_async(entry, advance=False)
            self.assertEqual(published.call_count, index + 1)
            task, (args, kwargs, _) = task_message(index, "dvr")
            self.assertEqual((task, args, kwargs), (gw.REFRESH_TASK_NAME, [], {}))
            app.tasks[task].apply(args=args, kwargs=kwargs, throw=True)

        error = ("401 Client Error: Unauthorized for url: https://example.invalid/player_api.php"
                 "?username=FakeReplayUser&password=FakeReplayPassword")
        self.account.updated_at = None  # New XC account with no successful refresh or streams.
        producers["_set_m3u_account_status"](1, "fetching")
        producers["_set_m3u_account_status"](1, "error", error, account_name=self.account.name, notify_error=True)
        for index in range(published.call_count):
            task_args(index)
        self.assertEqual(published.call_count, 0)
        failed_at = self.now
        for _ in range(20):
            poll()
            self.sent.assert_not_called()
        poll()
        self.sent.assert_called_once()
        self.assertEqual((self.now - failed_at).total_seconds(), 630)
        self.assertIn("refresh failing for 10 min (HTTP 401)", self.sent.call_args.args[2])
        self.epg.assert_not_called()

        self.now += datetime.timedelta(seconds=1)
        self.account.status = "success"
        self.account.updated_at = self.now
        emit_m3u_success()
        _, action, params = task_args(published.call_count - 1)
        poll()
        self.assertEqual(self.sent.call_count, 2)
        self.assertIn("cleared: Playlist 1", self.sent.call_args.args[2])
        self.assertNotIn("FakeReplayPassword", self.state_path.read_text())

        # Keep the success hook queued until a newer error has qualified.
        producers["_set_m3u_account_status"](1, "error", error, account_name=self.account.name, notify_error=True)
        for _ in range(21):
            poll()
        self.assertEqual(self.sent.call_count, 3)
        self.assertEqual(self.run_action(action, params)["status"], "warning")
        self.assertEqual(self.sent.call_count, 3)

        before = published.call_count
        epg_failed_at = self.now
        producers["_set_epg_source_status"](1, "error", error, source_name="Guide", notify_error=True)
        for index in range(before, published.call_count):
            task_args(index)
        self.assertEqual(published.call_count, before)
        poll()
        self.assertLessEqual((self.now - epg_failed_at).total_seconds(), 30)
        self.assertEqual(self.sent.call_count, 4)
        self.assertIn("Guide: HTTP 401", self.sent.call_args.args[2])
        producers["_set_epg_source_status"](1, "fetching")
        poll()
        self.assertEqual(self.sent.call_count, 4)
        producers["_set_epg_source_status"](1, "success")
        poll()
        self.assertEqual(self.sent.call_count, 5)
        self.assertIn("cleared: Guide: HTTP 401", self.sent.call_args.args[2])
        self.assertEqual(self.epg.call_count, 2)
        self.assertNotIn("coverage_low", self.state())
        self.assertNotIn("coverage_baseline", self.state())
        before = published.call_count
        self.assertEqual(emit_success("apps/epg/tasks.py", "epg_refresh", epg_source=guide, total_programs=2,
                                      channels_with_programs=1, skipped_programs=0, total_epg_count=1, mapped_count=1), 1)
        self.assertEqual(emit_success("apps/epg/sd_tasks.py", "epg_refresh", source=guide, total_programs=2,
                                      mapped_tvg_ids=[1], skipped_unmapped=0), 3)
        self.assertEqual(published.call_count, before + 4)
        for index in range(before, before + 4):
            self.assertEqual(task_args(index)[1:], ["on_epg_event", {
                "event": "epg_refresh", "payload": {
                    "source_name": "Guide", "programs": 2, "channels": 1, "skipped_programs": 0,
                    **({"unmapped_channels": 0} if index == before else {}),
                },
            }])
        subscribed = {event for action in self.plugin.actions for event in action.get("events", [])}
        self.assertEqual(subscribed, {"epg_refresh", "m3u_refresh"})
        outputs = (self.state_path.read_text(), str(self.sent.call_args_list), "\n".join(logs.output),
                   str(gw._system_event.call_args_list))
        for output in outputs:
            for credential in ("FakeReplayUser", "FakeReplayPassword", "player_api.php"):
                self.assertNotIn(credential, output)


class NotifierTests(unittest.TestCase):
    def test_legacy_targets_deliver_alongside_notification_urls(self):
        settings = {
            "server_label": "Example", "notify_urls": "jsons://example.com/notify",
            "telegram_bot_token": "123:FakeBotToken", "telegram_chat_id": "-1001",
            "notify_email": "a@example.com", "smtp_host": "example.net", "smtp_username": "FakeUser@example.net",
            "smtp_password": "Fake Pass:/@?%", "smtp_security": "ssl", "smtp_port": 465,
        }
        urls = gw._notify_urls(settings).split()
        self.assertEqual(urls[1], "tgram://123:FakeBotToken/-1001")
        self.assertEqual(urls[2], "mailto://FakeUser%40example.net:Fake%20Pass%3A%2F%40%3F%25@example.net:465"
                                  "?to=a%40example.com&security=ssl")
        with mock.patch.object(gw, "urlopen") as http, mock.patch.object(gw.smtplib, "SMTP_SSL") as smtp:
            server = smtp.return_value.__enter__.return_value
            server.send_message.return_value = {}
            result = gw.Plugin().run("test_alert", {}, {"settings": settings})
            self.assertEqual(result, {"status": "ok", "message": "Sent."})
            self.assertEqual([call.args[0].full_url for call in http.call_args_list],
                             ["https://example.com/notify", "https://api.telegram.org/bot123:FakeBotToken/sendMessage"])
            self.assertEqual(json.loads(http.call_args.args[0].data)["chat_id"], "-1001")
            server.login.assert_called_once_with("FakeUser@example.net", "Fake Pass:/@?%")
            self.assertEqual(server.send_message.call_args.args[0]["To"], "a@example.com")

    def test_legacy_smtp_relay_with_two_recipients_and_no_login(self):
        settings = {"server_label": "Example", "notify_email": "a@example.com, b@example.com",
                    "smtp_host": "example.net", "smtp_port": 2525, "smtp_security": "none"}
        with mock.patch.object(gw.smtplib, "SMTP") as smtp:
            server = smtp.return_value.__enter__.return_value
            server.send_message.return_value = {}
            self.assertEqual(gw.Plugin().run("test_alert", {}, {"settings": settings})["status"], "ok")
            smtp.assert_called_once_with("example.net", 2525, timeout=20)
            server.login.assert_not_called()
            server.starttls.assert_not_called()
            server.send_message.assert_called_once()
            message, = server.send_message.call_args.args
            self.assertEqual(message["From"], "dispatcharr@localhost")
            self.assertEqual(message["To"], "a@example.com, b@example.com")

    def test_notifier_block_sha256(self):
        source = PLUGIN_PATH.read_bytes()
        block = source.split(b'# --- notifier: begin ---\n', 1)[1].split(b'# --- notifier: end ---\n', 1)[0]
        self.assertEqual(hashlib.sha256(block).hexdigest(), NOTIFIER_SHA256)

    def test_http_schemes(self):
        cases = (
            ('tgram://123:Fake%54oken/-1001', 'https://api.telegram.org/bot123:FakeToken/sendMessage',
             {'Content-type': 'application/json'}, {'chat_id': '-1001', 'text': 'Title\nBody'}),
            ('discord://FakeID/FakeToken', 'https://discord.com/api/webhooks/FakeID/FakeToken',
             {'Content-type': 'application/json'}, {'content': 'Title\nBody'}),
            ('slack://FakeT/FakeB/FakeToken', 'https://hooks.slack.com/services/FakeT/FakeB/FakeToken',
             {'Content-type': 'application/json'}, {'text': 'Title\nBody'}),
            ('ntfy://FakeUser:Fake%20Pass@example.com/FakeTopic', 'http://example.com/FakeTopic',
             {'Content-type': 'text/plain; charset=utf-8', 'Title': b'Title',
              'Authorization': b'Basic RmFrZVVzZXI6RmFrZSBQYXNz'}, b'Body'),
            ('ntfys://example.com/FakeTopic', 'https://example.com/FakeTopic',
             {'Content-type': 'text/plain; charset=utf-8', 'Title': b'Title'}, b'Body'),
            ('ntfy://FakeTopic', 'https://ntfy.sh/FakeTopic',
             {'Content-type': 'text/plain; charset=utf-8', 'Title': b'Title'}, b'Body'),
            ('gotify://example.com/FakeToken', 'http://example.com/message',
             {'Content-type': 'application/json', 'X-gotify-key': 'FakeToken'}, {'title': 'Title', 'message': 'Body'}),
            ('gotifys://example.com/FakeToken', 'https://example.com/message',
             {'Content-type': 'application/json', 'X-gotify-key': 'FakeToken'}, {'title': 'Title', 'message': 'Body'}),
            ('pover://Fake%55ser@FakeToken', 'https://api.pushover.net/1/messages.json',
             {'Content-type': 'application/x-www-form-urlencoded'},
             {'user': ['FakeUser'], 'token': ['FakeToken'], 'title': ['Title'], 'message': ['Body']}),
            ('json://example.com/Path?key=Fake%20Token', 'http://example.com/Path?key=Fake%20Token',
             {'Content-type': 'application/json'}, {'title': 'Title', 'body': 'Body', 'type': 'info'}),
            ('jsons://example.com/Path', 'https://example.com/Path',
             {'Content-type': 'application/json'}, {'title': 'Title', 'body': 'Body', 'type': 'info'}),
        )
        for url, endpoint, headers, body in cases:
            with self.subTest(url=url), mock.patch.object(gw, 'urlopen') as http:
                self.assertEqual(gw.notify(url, 'Title', 'Body', timeout=3), [])
                http.assert_called_once()
                request, = http.call_args.args
                self.assertEqual(request.full_url, endpoint)
                self.assertEqual(request.get_method(), 'POST')
                self.assertEqual(dict(request.header_items()), {'User-agent': 'Dispatcharr-GuideWatchdog/1.3.0', **headers})
                content_type = headers['Content-type']
                if content_type == 'application/json':
                    data = json.loads(request.data)
                elif content_type == 'application/x-www-form-urlencoded':
                    data = parse_qs(request.data.decode())
                else:
                    data = request.data
                self.assertEqual(data, body)
                self.assertEqual(http.call_args.kwargs['timeout'], 3)
                self.assertTrue(http.call_args.kwargs['context'].check_hostname)

    def test_smtp_modes_and_relay(self):
        for security, credential, port in (('starttls', True, 587), ('ssl', True, 465), ('none', False, 2525)):
            with (self.subTest(security=security), mock.patch.object(gw.smtplib, 'SMTP') as smtp,
                  mock.patch.object(gw.smtplib, 'SMTP_SSL') as smtp_ssl):
                factory = smtp_ssl if security == 'ssl' else smtp
                server = factory.return_value.__enter__.return_value
                server.send_message.return_value = {}
                authority = 'FakeUser%40example.com:Fake%20Pass@example.net' if credential else 'example.net:2525'
                url = f'mailto://{authority}?to=a@example.com,b@example.com&security={security}'
                self.assertEqual(gw.notify(url, 'Title', 'Body'), [])
                self.assertEqual(factory.call_args.args, ('example.net', port))
                self.assertEqual(factory.call_args.kwargs['timeout'], 20)
                if security == 'ssl':
                    self.assertTrue(factory.call_args.kwargs['context'].check_hostname)
                if security == 'starttls':
                    self.assertTrue(server.starttls.call_args.kwargs['context'].check_hostname)
                else:
                    server.starttls.assert_not_called()
                if credential:
                    server.login.assert_called_once_with('FakeUser@example.com', 'Fake Pass')
                else:
                    server.login.assert_not_called()
                msg, = server.send_message.call_args.args
                self.assertEqual(msg['From'], 'FakeUser@example.com' if credential else 'dispatcharr@localhost')
                self.assertEqual(msg['To'], 'a@example.com, b@example.com')
                self.assertEqual(msg['Subject'], 'Title')
                self.assertEqual(msg.get_content(), 'Body\n')

    def test_telegram_and_discord_split_without_losing_text(self):
        message = 'x' * 10000 + 'Ω'
        for url, key, size in (('tgram://123:FakeToken/1', 'text', 3900),
                               ('discord://FakeID/FakeToken', 'content', 1900)):
            with self.subTest(key=key), mock.patch.object(gw, 'urlopen') as http:
                self.assertEqual(gw.notify(url, 'Title', message), [])
                parts = [json.loads(call.args[0].data)[key] for call in http.call_args_list]
                self.assertEqual(''.join(parts), 'Title\n' + message)
                self.assertEqual([len(part) for part in parts[:-1]], [size] * (len(parts) - 1))
                self.assertLessEqual(len(parts[-1]), size)

    def test_notify_post_sets_default_user_agent_and_preserves_custom(self):
        with mock.patch.object(gw, 'urlopen') as http:
            gw._notify_post('https://discord.com/api/webhooks/1/tok', {'content': 'hi'}, 5)
            self.assertEqual(http.call_args.args[0].get_header('User-agent'), 'Dispatcharr-GuideWatchdog/1.3.0')
        with mock.patch.object(gw, 'urlopen') as http:
            gw._notify_post('https://example.com/hook', b'{}', 5, headers={'user-agent': 'Custom/1.0'})
            self.assertEqual(http.call_args.args[0].get_header('User-agent'), 'Custom/1.0')

    def test_test_alert_url_separators_and_blank_setting(self):
        plugin = gw.Plugin()
        for separator in (' ', '\n'):
            settings = {'server_label': 'Example', 'notify_urls': separator.join(('jsons://example.com/One', 'jsons://example.com/Two'))}
            with mock.patch.object(gw, 'urlopen') as http:
                result = plugin.run('test_alert', {}, {'settings': settings})
                self.assertEqual(result['status'], 'ok')
                self.assertEqual([call.args[0].full_url for call in http.call_args_list],
                                 ['https://example.com/One', 'https://example.com/Two'])
                self.assertEqual(json.loads(http.call_args.args[0].data)['title'], '✅ Guide Watchdog (Example) test')
        with mock.patch.object(gw, 'urlopen') as http:
            self.assertEqual(plugin.run('test_alert', {}, {'settings': {}})['status'], 'error')
            http.assert_not_called()

    def test_safe_errors_in_return_values_action_and_logs(self):
        urls = ('mailto://FakeUser:FakePass@example.com?to=a@example.net '
                'tgram://123:FakeBotToken/42 pover://FakeMalformed '
                'fake://FakeSchemeSecret jsons://example.com/healthy')
        expected = ['target 1 (email): SMTP error 535', 'target 2 (telegram): HTTP 401',
                    'target 3 (pushover): invalid target', 'target 4: unsupported scheme']

        def respond(request, **kwargs):
            if request.host == 'api.telegram.org':
                raise gw.HTTPError(request.full_url, 401, 'FakeBotToken', {}, None)
            return http.return_value

        with mock.patch.object(gw, 'urlopen') as http, mock.patch.object(gw.smtplib, 'SMTP') as smtp:
            http.side_effect = respond
            smtp.return_value.__enter__.return_value.login.side_effect = gw.smtplib.SMTPAuthenticationError(535, b'FakePass')
            self.assertCountEqual(gw.notify(urls, 'Title', 'Body'), expected)
            with self.assertLogs(gw.LOGGER, 'WARNING') as logs:
                result = gw.Plugin().run('test_alert', {}, {'settings': {'notify_urls': urls}})
            self.assertEqual(result['status'], 'error')
            self.assertCountEqual(result['message'].splitlines(), expected)
            self.assertCountEqual([record.getMessage() for record in logs.records], expected)
            self.assertEqual([call.args[0].host for call in http.call_args_list],
                             ['api.telegram.org', 'example.com', 'api.telegram.org', 'example.com'])

    def test_safe_transport_errors(self):
        url = 'jsons://example.com/FakeSecret'
        for error, reason in ((TimeoutError('FakeSecret'), 'timed out'),
                              (gw.ssl.SSLError('FakeSecret'), 'TLS error'),
                              (OSError('FakeSecret'), 'connection failed')):
            with mock.patch.object(gw, 'urlopen', side_effect=error):
                self.assertEqual(gw.notify(url, 'Title', 'Body'), [f'target 1 (json): {reason}'])


if __name__ == "__main__":
    unittest.main()
