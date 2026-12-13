from __future__ import annotations

import importlib.util
import json
import sys
import time
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch


def load_personal_core(path=None, redis_client=None):
    path = path or Path(__file__).resolve().parents[1] / "cores" / "personal_core.py"
    spec = importlib.util.spec_from_file_location("personal_core_for_sync_test", path)
    core = importlib.util.module_from_spec(spec)
    helpers = SimpleNamespace(
        extract_json=Mock(),
        get_llm_client_from_env=Mock(),
        llm_structured_chat=Mock(),
        redis_client=redis_client if redis_client is not None else Mock(),
    )
    with patch.dict(sys.modules, {
        "helpers": helpers,
        "notify": SimpleNamespace(
            core_notifier_platforms=Mock(),
            dispatch_notification=Mock(),
            notifier_destination_catalog=Mock(),
        ),
        "dotenv": SimpleNamespace(load_dotenv=lambda: None),
        "requests": ModuleType("requests"),
        "tateros": SimpleNamespace(integration_store=Mock()),
    }):
        spec.loader.exec_module(core)
    return core


class Mailbox:
    def __init__(self, uids, validity=1, unavailable=()):
        self.uids = uids
        self.validity = validity
        self.unavailable = unavailable
        self.attempted = []

    def login(self, *_args):
        return "OK", []

    def select(self, _mailbox, *, readonly):
        assert readonly
        return "OK", [str(len(self.uids)).encode()]

    def response(self, key):
        values = {"UIDVALIDITY": self.validity, "UIDNEXT": max(self.uids, default=0) + 1}
        return key, [str(values[key]).encode()]

    def uid(self, command, *args):
        if command == "search":
            query = args[-1]
            lower_bound = int(query.split("UID ", 1)[1].split(":")[0]) if "UID " in query else 0
            matches = [uid for uid in self.uids if uid >= lower_bound]
            # IMAP sequence ranges can include the last existing UID even when it precedes the requested start.
            if not matches and self.uids:
                matches = [self.uids[-1]]
            return "OK", [" ".join(map(str, matches)).encode()]
        uid = int(args[0])
        self.attempted.append(uid)
        if uid in self.unavailable:
            return "NO", []
        message = f"Subject: Message {uid}\r\nMessage-ID: <uid-{uid}@fixture.test>\r\n\r\nHello".encode()
        return "OK", [(b"data", message)]

    def close(self):
        return "OK", []

    def logout(self):
        return "BYE", []


class PersonalCoreSyncTests(unittest.TestCase):
    def setUp(self):
        self.core = load_personal_core()
        self.account = {
            "account_id": "fixture_mailbox",
            "email_address": "person@example.test",
            "email_password": "synthetic",
            "imap_host": "example.test",
        }

    def fetch(self, mailbox, checkpoint=None, *, recover=False):
        self.core.imaplib = SimpleNamespace(IMAP4_SSL=lambda **_kwargs: mailbox)
        settings = {"lookback_limit": 40, "scan_days": 21}
        return self.core._fetch_new_emails_for_account(
            self.account, settings, checkpoint=self.core._mail_checkpoint(checkpoint), recover=recover
        )

    def test_catches_up_in_order_and_stops_before_failed_uid(self):
        uids = list(range(101, 161))
        first = self.fetch(Mailbox(uids, unavailable={122}), "100")
        self.assertEqual([row["uid"] for row in first["emails"]], list(range(101, 122)))
        self.assertFalse(first["ok"])
        self.assertEqual(first["checkpoint"]["uid"], 121)
        second = self.fetch(Mailbox(uids), json.dumps(first["checkpoint"]))
        self.assertEqual([row["uid"] for row in second["emails"]], list(range(122, 161)))
        empty = self.fetch(Mailbox(uids), json.dumps(second["checkpoint"]))
        self.assertEqual(empty["emails"], [])
        self.assertEqual(empty["checkpoint"], second["checkpoint"])

    def test_batch_limit_recovery_and_mailbox_generation(self):
        inbox = Mailbox(list(range(101, 161)))
        first = self.fetch(inbox, "100")
        self.assertEqual(first["checkpoint"]["uid"], 140)
        recovered = self.fetch(inbox, json.dumps(first["checkpoint"]), recover=True)
        self.assertEqual([row["uid"] for row in recovered["emails"]], list(range(101, 141)))
        replacement = self.fetch(Mailbox([1, 2], validity=2), json.dumps(first["checkpoint"]))
        self.assertEqual([row["uid"] for row in replacement["emails"]], [1, 2])
        self.assertEqual(replacement["checkpoint"]["uidvalidity"], 2)

    def test_caldav_failure_and_invalid_payload_are_distinct_from_empty(self):
        url = "https://example.test/calendars/"
        kwargs = {"auth": ("test", "synthetic"), "start_ts": 10, "end_ts": 100}
        self.core._caldav_request = Mock(return_value=SimpleNamespace(status_code=503))
        with self.assertRaises(self.core._CalendarReportError):
            self.core._caldav_report_events(url, **kwargs)
        self.core._caldav_request.return_value = SimpleNamespace(status_code=207, text="<error />")
        with self.assertRaises(ValueError):
            self.core._caldav_report_events(url, **kwargs)
        self.core._caldav_request.return_value = SimpleNamespace(
            status_code=207, text='<d:multistatus xmlns:d="DAV:"/>'
        )
        self.assertEqual(self.core._caldav_report_events(url, **kwargs), [])

    def test_limited_calendar_snapshot_preserves_unseen_events(self):
        now = time.time()
        event = {"id": "one", "starts_ts": now + 86400, "source": "calendar", "calendar_account_id": "fixture_mailbox"}
        profile = {"upcoming_events": [event]}
        snapshot = {"range_start": now, "range_end": now + 604800, "complete": False}
        result, _ = self.core._merge_calendar_events_into_profile(profile, self.account, [], {}, snapshot=snapshot)
        self.assertEqual(result["upcoming_events"], [event])
        result, _ = self.core._merge_calendar_events_into_profile(profile, self.account, [], {}, snapshot={**snapshot, "complete": True})
        self.assertEqual(result["upcoming_events"], [])

    def test_legacy_calendar_names_are_sanitized_on_read(self):
        self.core.redis_client.get.return_value = json.dumps({
            "upcoming_events": [{"id": "demo", "source": "calendar", "calendar_name": "https://user:dummy@example.test/token.ics"}],
        })
        self.assertEqual(self.core._load_profile("fixture")["upcoming_events"][0]["calendar_name"], "Connected calendar")

    def test_expired_renewal_is_excluded_from_assistant_context(self):
        now = time.time()
        stale = {"merchant": "Old renewal", "next_charge_ts": now - 86400}
        current = {"merchant": "Upcoming renewal", "next_charge_ts": now + 86400}
        self.core._load_profile = lambda _: {"subscriptions": [stale, current]}
        result = self.core._upcoming_subscriptions_for_prompt(days=7, limit=1, profile_ids=["fixture"])
        self.assertEqual([row["merchant"] for row in result], ["Upcoming renewal"])
        self.assertEqual(self.core._subscription_status(stale, now_ts=now), "archived")

    def test_manual_action_status_survives_new_email_and_archive_prioritizes_open_tasks(self):
        now = time.time()
        old = {"id": "123", "title": "Pay invoice", "due_ts": now - 86400 * 40, "status": "open", "kind": "payment_due"}
        done = {**old, "user_status": "done", "reviewed_ts": now}
        updated = {**old, "source_updated_ts": now + 1}
        future = {**old, "id": "456", "title": "Pick up groceries", "due_ts": now + 86400}
        self.assertEqual(self.core._action_status(old, now_ts=now), "archived")
        result = self.core._cleanup_action_items([done, updated, future], max_items=2)
        self.assertEqual([row["id"] for row in result], ["456", "123"])
        self.assertEqual(self.core._action_status(result[1], now_ts=now), "done")

    def test_reservation_updates_keep_the_original_id(self):
        now = time.time()
        source_email = {
            "id": "mail-1", "account_id": "fixture_mailbox", "from": "Tickets <updates@example.test>",
            "subject": "Reservation AB-123", "body": "Your ticket reference is AB123.", "date_ts": now,
        }
        plan = {
            "title": "Train booking", "confidence": 0.94, "reservation_ref": "AB-123",
            "starts_at": self.core._iso_from_ts(now + 86400), "email_id": "mail-1",
        }
        first = self.core._normalize_event_row(plan, min_conf=0.6, source_email=source_email)
        change = self.core._normalize_event_row({
            **plan, "email_id": "mail-2", "status": "rescheduled", "starts_at": self.core._iso_from_ts(now + 86400 * 2),
        }, min_conf=0.6, source_email={**source_email, "date_ts": now + 10})
        result, proposed = self.core._merge_event_rows([first], [change], max_items=30)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["id"], first["id"])
        self.assertEqual(result[0]["starts_ts"], change["starts_ts"])
        self.assertEqual(proposed, [])
        cancellation = self.core._normalize_event_row({
            **plan, "email_id": "mail-3", "status": "canceled", "starts_at": None,
        }, min_conf=0.6, source_email={**source_email, "date_ts": now + 20})
        result, _ = self.core._merge_event_rows(result, [cancellation, first], max_items=30)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["status"], "canceled")
        self.assertEqual(result[0]["id"], first["id"])

    def test_replayed_old_billing_notice_does_not_reopen_canceled_subscription(self):
        now = time.time()
        original = {
            "id": "sub1", "merchant": "Cloud storage", "plan": "Plus", "cadence": "monthly",
            "next_charge_ts": now + 86400, "source_updated_ts": now, "subscription_ref": "ref123",
        }
        canceled = {
            **original, "id": "sub2", "status": "canceled", "next_charge_ts": 0.0, "source_updated_ts": now + 60,
        }
        result = self.core._dedupe_subscriptions([original, canceled, original], max_items=30)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["id"], "sub1")
        self.assertEqual(result[0]["status"], "canceled")
        self.assertEqual(result[0]["next_charge_ts"], original["next_charge_ts"])


if __name__ == "__main__":
    unittest.main()
