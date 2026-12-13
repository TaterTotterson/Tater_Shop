import asyncio
import json
import time
import unittest
from datetime import datetime
from unittest.mock import patch

from tests.test_memory_core_history_cursor import FakeRedis, _load_memory_core


class MemoryRedis(FakeRedis):
    def __init__(self):
        super().__init__()
        self.hashes = {
            "memory_core_settings": {
                "use_people_identities": "false",
                "min_confidence": "0.65",
                "hydra_max_items": "12",
                "profile_card_items": "8",
                "recall_max_items": "12",
            }
        }

    def delete(self, *keys):
        deleted = 0
        for key in keys:
            if key in self.values:
                deleted += 1
                self.values.pop(key, None)
        return deleted

    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    def hset(self, key, mapping=None, **kwargs):
        bucket = self.hashes.setdefault(key, {})
        updates = dict(mapping or {})
        updates.update(kwargs)
        bucket.update(updates)
        return len(updates)

    def scan_iter(self, match="*", count=100):
        del count
        import fnmatch

        for key in sorted(self.values.keys() | self.lists.keys() | self.hashes.keys()):
            if fnmatch.fnmatch(key, match):
                yield key

    def pipeline(self):
        return MemoryPipeline(self)


class MemoryPipeline:
    def __init__(self, redis):
        self.redis = redis
        self.operations = []

    def set(self, *args):
        self.operations.append((self.redis.set, args))

    def delete(self, *args):
        self.operations.append((self.redis.delete, args))

    def execute(self):
        return [operation(*args) for operation, args in self.operations]


class MemoryCoreContinuityTests(unittest.TestCase):
    def setUp(self):
        self.redis = MemoryRedis()
        self.core = _load_memory_core(self.redis)

    def test_explicit_equal_confidence_correction_supersedes_with_history(self):
        doc = self.core.load_memory_doc(self.redis, "mem:user:webui:fred", now=100.0)
        self.assertTrue(
            self.core.merge_observation(
                doc,
                {"candidate_key": "favorite_color", "value": "blue", "confidence": 0.9, "evidence": ["m1"]},
                min_confidence=0.65,
                default_ttl_sec=0,
                allow_new_keys=True,
                now=100.0,
            )
        )
        self.assertFalse(
            self.core.merge_observation(
                doc,
                {"candidate_key": "favorite_color", "value": "green", "confidence": 0.9, "evidence": ["m2"]},
                min_confidence=0.65,
                default_ttl_sec=0,
                allow_new_keys=True,
                now=200.0,
            )
        )
        self.assertTrue(
            self.core.merge_observation(
                doc,
                {
                    "candidate_key": "favorite_color",
                    "value": "green",
                    "confidence": 0.9,
                    "evidence": ["m2"],
                    "explicit_correction": True,
                },
                min_confidence=0.65,
                default_ttl_sec=0,
                allow_new_keys=True,
                now=200.0,
            )
        )
        self.assertEqual(doc["facts"]["favorite_color"]["value"], "green")
        self.assertEqual(doc["facts"]["favorite_color"]["valid_from"], 200.0)
        self.assertEqual(doc["retired_facts"][0]["value"], "blue")
        self.assertEqual(doc["retired_facts"][0]["valid_to"], 200.0)
        self.assertEqual(doc["retired_facts"][0]["reason"], "corrected")

    def test_extraction_payload_preserves_corrections_and_high_value_episodes(self):
        normalized = self.core._normalize_observation_payload(
            {
                "user_observations": [
                    {
                        "user_id": "fred",
                        "candidate_key": "favorite_color",
                        "value": "green",
                        "confidence": 0.9,
                        "evidence": ["m2"],
                        "explicit_correction": True,
                    }
                ],
                "room_observations": [],
                "user_removals": [],
                "room_removals": [],
                "user_episodes": [
                    {
                        "user_id": "fred",
                        "summary": "We decided to ship the memory update together.",
                        "kind": "decision",
                        "topics": ["memory", "release"],
                        "outcome": "One cohesive update.",
                        "commitments": ["Run regression tests"],
                        "status": "open",
                        "salience": 0.9,
                        "evidence": ["m2"],
                    }
                ],
                "room_episodes": [],
            },
            known_user_ids=["fred"],
            known_message_ids={"m2"},
            fallback_evidence_id="m2",
            current_user_profiles={"fred": {"favorite_color": {"value": "blue"}}},
            current_room_profile={},
            message_timestamps={"m2": 222.0},
        )
        self.assertTrue(normalized["user"][0]["explicit_correction"])
        self.assertEqual(normalized["user"][0]["operation"], "replace")
        self.assertEqual(normalized["user_episodes"][0]["occurred_at"], 222.0)
        self.assertEqual(normalized["user_episodes"][0]["commitments"], ["Run regression tests"])

    def test_episode_store_is_bounded_and_consolidates_duplicates(self):
        owner = "mem:user:webui:fred"
        first = {
            "summary": "We decided to keep prompt caching enabled for Hydra.",
            "kind": "decision",
            "topics": ["Hydra", "prompt caching"],
            "salience": 0.9,
            "status": "historical",
            "evidence": ["m1"],
            "occurred_at": 100.0,
        }
        duplicate = dict(first, evidence=["m2"], outcome="Keep the cache enabled.")
        self.assertEqual(
            self.core._memory_store_episodes(self.redis, owner, [first], min_salience=0.7, max_items=25, now_ts=100.0),
            1,
        )
        self.assertEqual(
            self.core._memory_store_episodes(self.redis, owner, [duplicate], min_salience=0.7, max_items=25, now_ts=110.0),
            1,
        )
        episodes = self.core._memory_load_episodes(self.redis, owner)
        self.assertEqual(len(episodes), 1)
        self.assertEqual(episodes[0]["evidence"], ["m1", "m2"])
        self.assertEqual(episodes[0]["outcome"], "Keep the cache enabled.")

    def test_profile_card_is_cached_and_excludes_sensitive_facts(self):
        owner = "mem:user:webui:fred"
        doc = {
            "schema_version": 2,
            "last_updated": 500.0,
            "facts": {
                "communication_style": {"value": "concise", "confidence": 0.9, "updated_at": 500.0},
                "health_condition": {"value": "private", "confidence": 0.9, "updated_at": 500.0},
            },
        }
        card = self.core._memory_profile_card(self.redis, owner, doc, max_items=8)
        self.assertEqual(card["items"], [{"key": "communication_style", "value": "concise"}])
        self.assertIn(self.core._memory_aux_key("profile", owner), self.redis.values)

    def test_consolidation_canonicalizes_aliases_without_losing_history(self):
        doc = {
            "facts": {
                "favourite_colour": {"value": "orange", "confidence": 0.8, "updated_at": 100.0},
                "favorite_color": {"value": "purple", "confidence": 0.9, "updated_at": 200.0},
            },
            "retired_facts": [],
            "last_updated": 200.0,
        }
        changed = self.core._memory_consolidate_doc(doc, scope="user", now_ts=300.0)
        self.assertEqual(changed, 1)
        self.assertNotIn("favourite_colour", doc["facts"])
        self.assertEqual(doc["facts"]["favorite_color"]["value"], "purple")
        self.assertEqual(doc["retired_facts"][0]["value"], "orange")

    def test_recall_searches_current_past_and_episodic_memory(self):
        owner = "mem:user:webui:fred"
        doc = {
            "schema_version": 2,
            "last_updated": 300.0,
            "facts": {
                "release_branch": {
                    "value": "main",
                    "confidence": 0.95,
                    "evidence": ["m3"],
                    "updated_at": 300.0,
                    "valid_from": 300.0,
                }
            },
            "retired_facts": [
                {
                    "key": "release_branch",
                    "value": "develop",
                    "confidence": 0.9,
                    "evidence": ["m1"],
                    "valid_from": 100.0,
                    "valid_to": 300.0,
                    "reason": "corrected",
                }
            ],
        }
        self.core.save_memory_doc(self.redis, owner, doc, now=300.0)
        self.core._memory_store_episodes(
            self.redis,
            owner,
            [
                {
                    "summary": "We moved releases from develop to the main branch.",
                    "kind": "decision",
                    "topics": ["release", "branch"],
                    "salience": 0.9,
                    "status": "historical",
                    "evidence": ["m2"],
                    "occurred_at": 250.0,
                }
            ],
            min_salience=0.7,
            max_items=25,
            now_ts=250.0,
        )
        results = self.core._hydra_memory_search_doc(
            redis_obj=self.redis,
            owner_doc_key=owner,
            query_text="what did we decide about the release branch",
            max_items=10,
            include_history=True,
        )
        self.assertEqual({row["type"] for row in results}, {"fact", "past_fact", "episode"})
        self.assertTrue(all("why_remembered" in row for row in results))

    def test_recall_tool_is_deterministic_and_requires_no_llm(self):
        owner = "mem:user:webui:fred"
        self.core.save_memory_doc(
            self.redis,
            owner,
            {
                "schema_version": 2,
                "last_updated": 100.0,
                "facts": {"favorite_console": {"value": "Dreamcast", "confidence": 0.9, "updated_at": 100.0}},
            },
            now=100.0,
        )
        result = asyncio.run(
            self.core.run_hydra_kernel_tool(
                tool_id="memory_recall",
                args={"query": "favorite console", "include_room": False},
                platform="webui",
                scope="session:test",
                origin={"user_id": "fred", "username": "Fred"},
                llm_client=None,
                redis_client=self.redis,
            )
        )
        self.assertTrue(result["ok"])
        self.assertEqual(result["results"][0]["value"], "Dreamcast")

    def test_unrelated_recall_does_not_invent_a_personal_memory(self):
        owner = "mem:user:webui:fred"
        self.core.save_memory_doc(
            self.redis,
            owner,
            {
                "schema_version": 2,
                "last_updated": 100.0,
                "facts": {"favorite_console": {"value": "Dreamcast", "confidence": 0.9, "updated_at": 100.0}},
            },
            now=100.0,
        )
        results = self.core._hydra_memory_search_doc(
            redis_obj=self.redis,
            owner_doc_key=owner,
            query_text="where did I park the bicycle",
            max_items=10,
            include_history=True,
        )
        self.assertEqual(results, [])

    def test_prompt_context_is_natural_and_does_not_expose_confidence(self):
        owner = "mem:user:webui:fred"
        self.core.save_memory_doc(
            self.redis,
            owner,
            {
                "schema_version": 2,
                "last_updated": 100.0,
                "facts": {"communication_style": {"value": "concise", "confidence": 0.91, "updated_at": 100.0}},
            },
            now=100.0,
        )
        payload = self.core.get_hydra_memory_context_payload(
            platform="webui",
            scope="session:test",
            origin={"user_id": "fred", "username": "Fred"},
            redis_client=self.redis,
            user_text="hello",
        )
        fragments = self.core.get_hydra_system_prompt_fragments(
            role="hermes",
            platform="webui",
            scope="session:test",
            origin={"user_id": "fred", "username": "Fred"},
            redis_client=self.redis,
            memory_context=payload,
        )
        prompt = fragments["hermes"][0]
        self.assertIn("Known about Fred", prompt)
        self.assertIn("Communication style: concise", prompt)
        self.assertNotIn("0.91", prompt)
        self.assertLessEqual(len(prompt), 2300)

    def test_memory_ui_keeps_records_editable_in_all_and_filtered_views(self):
        owner = "mem:user:webui:fred"
        self.core.save_memory_doc(
            self.redis,
            owner,
            {
                "schema_version": 2,
                "last_updated": 300.0,
                "facts": {
                    "favorite_color": {
                        "value": "orange",
                        "confidence": 0.95,
                        "evidence": ["m2"],
                        "updated_at": 300.0,
                    }
                },
                "retired_facts": [
                    {
                        "key": "favorite_color",
                        "value": "blue",
                        "confidence": 0.9,
                        "evidence": ["m1"],
                        "valid_from": 100.0,
                        "valid_to": 300.0,
                        "reason": "corrected",
                    }
                ],
            },
            now=300.0,
        )
        self.core._memory_store_episodes(
            self.redis,
            owner,
            [
                {
                    "summary": "We agreed to finish the memory dashboard.",
                    "kind": "commitment",
                    "commitments": ["Finish the memory dashboard"],
                    "status": "open",
                    "salience": 0.95,
                    "evidence": ["m3"],
                    "occurred_at": 310.0,
                }
            ],
            min_salience=0.7,
            max_items=25,
            now_ts=310.0,
        )

        self.core.save_memory_doc(
            self.redis,
            "mem:room:discord:garden",
            {"schema_version": 2, "facts": {
                "preferred_topic": {"value": "Gardening", "confidence": 0.95, "updated_at": 310.0},
            }},
            now=310.0,
        )
        payload = self.core.get_htmlui_tab_data()["ui"]

        self.assertEqual(payload["default_tab"], "knows")
        self.assertEqual(
            [tab["label"] for tab in payload["manager_tabs"]],
            ["Saved memories", "Overview", "People links", "Tools & privacy"],
        )
        groups = payload["manager_tabs"][0]["groups"]
        self.assertEqual([group["label"] for group in groups], ["All", "People", "Rooms"])
        for group in groups:
            self.assertEqual(payload["workspace"]["screens"][group["key"]]["layout"], "memories")

        items = payload["item_forms"]
        person = next(form for form in items if form["group"] == "person_memories")
        room = next(form for form in items if form["group"] == "room_memories")
        self.assertCountEqual(
            [form["id"] for form in items if form["group"] == "all_memories"],
            [person["id"], room["id"]],
        )
        self.assertEqual(self.core._memory_core_ui_parse_scope_token(person["id"]), ("user", "webui", "fred"))
        self.assertEqual(self.core._memory_core_ui_parse_scope_token(room["id"]), ("room", "discord", "garden"))
        self.assertEqual(
            [section["label"] for section in person["sections"]],
            ["Facts & preferences", "Recent chapters", "Still in progress", "Memory history"],
        )
        self.assertEqual(payload["manager_tabs"][0]["group_navigation"], "list")
        self.assertEqual(payload["manager_tabs"][-1]["group_navigation"], "sidebar")
        self.assertEqual(person["preview_layout"], "memory_record")
        facts = person["sections"][0]["fields"][0]
        self.assertEqual(facts["presentation"], "definition_list")
        self.assertEqual(facts["rows"][0]["title"], "Favorite color")
        self.assertEqual(facts["rows"][0]["value"], "orange")
        self.assertTrue(all(section["collapsible"] for section in person["sections"][1:]))
        self.assertEqual(person["save_action"], "memory_manage_scope")
        self.assertEqual(person["remove_action"], "memory_remove_doc")
        fields = {field["key"]: field for field in person["popup_fields"]}
        self.assertEqual(fields["forget_keys"]["options"][0]["value"], "favorite_color")
        self.assertTrue(fields["forget_episode_ids"]["options"])
        self.assertTrue(fields["raw_memory_json"]["read_only"])

        tool_groups = payload["manager_tabs"][-1]["groups"]
        self.assertEqual([group["label"] for group in tool_groups], ["Test recall", "Export", "Restore backup", "Erase all memory"])
        tool_values = {
            form["group"]: {field["key"]: field for field in form["fields"]}
            for form in items if form.get("save_action") == "memory_run_tool"
        }
        self.assertEqual(
            [option["value"] for option in tool_values["memory_export"]["tool_action"]["options"]],
            ["export_report_pdf", "export_report_txt", "export_backup_json"],
        )
        self.assertEqual(tool_values["memory_restore"]["tool_action"]["value"], "import_backup_json")
        self.assertTrue(tool_values["memory_restore"]["restore_settings"]["value"])
        self.assertEqual(tool_values["memory_erase"]["tool_action"]["value"], "wipe_all_memory")
        self.assertEqual(tool_values["memory_erase"]["confirm_text"]["value"], "")

    def test_memory_ui_can_correct_facts_and_forget_selected_memories(self):
        owner = "mem:user:webui:fred"
        self.core.save_memory_doc(
            self.redis,
            owner,
            {
                "schema_version": 2,
                "last_updated": 100.0,
                "facts": {
                    "favorite_color": {"value": "blue", "confidence": 0.9, "evidence": ["m1"], "updated_at": 100.0},
                    "communication_style": {"value": "formal", "confidence": 0.9, "evidence": ["m1"], "updated_at": 100.0},
                },
            },
            now=100.0,
        )
        self.core._memory_store_episodes(
            self.redis,
            owner,
            [{"summary": "Temporary chapter", "kind": "milestone", "salience": 0.9, "evidence": ["m2"], "occurred_at": 120.0}],
            min_salience=0.7,
            max_items=25,
            now_ts=120.0,
        )
        episode_id = self.core._memory_load_episodes(self.redis, owner)[0]["id"]
        token = self.core._memory_core_ui_scope_token("user", "webui", "fred")

        result = self.core.handle_htmlui_tab_action(
            action="memory_manage_scope",
            payload={
                "id": token,
                "values": {
                    "edit_key": "favorite_color",
                    "edit_value": "orange",
                    "forget_keys": ["communication_style"],
                    "forget_episode_ids": [episode_id],
                },
            },
        )

        self.assertTrue(result["ok"])
        doc = self.core.load_memory_doc(self.redis, owner)
        self.assertEqual(doc["facts"]["favorite_color"]["value"], "orange")
        self.assertNotIn("communication_style", doc["facts"])
        self.assertEqual(doc["retired_facts"][0]["value"], "blue")
        self.assertEqual(self.core._memory_load_episodes(self.redis, owner), [])

    def test_memory_ui_recall_test_returns_readable_results(self):
        owner = "mem:user:webui:fred"
        self.core.save_memory_doc(
            self.redis,
            owner,
            {
                "schema_version": 2,
                "last_updated": 100.0,
                "facts": {"favorite_console": {"value": "Dreamcast", "confidence": 0.9, "evidence": ["m1"], "updated_at": 100.0}},
            },
            now=100.0,
        )

        message = self.core._memory_core_ui_run_tool_action(
            tool_action="recall_memory",
            import_backup_json="",
            import_backup_path="",
            replace_existing=False,
            restore_settings=True,
            confirm_text="",
            recall_target=owner,
            recall_query="favorite console",
            recall_include_history=True,
        )

        self.assertIn("Favorite console: Dreamcast", message)
        self.assertEqual(self.redis.hashes[self.core._MEMORY_CORE_UI_LAST_TOOL_HASH]["action"], "recall_memory")


    def test_erase_anchors_retained_history_and_resumes_learning_new_messages(self):
        key = "webui:chat_history"
        old = [json.dumps({"role": "user", "user_id": "fred", "content": f"Old fact {idx}"}) for idx in range(5)]
        self.redis.lists[key] = old.copy()
        self.core.save_memory_doc(self.redis, "mem:user:webui:fred", {
            "facts": {"favorite_color": {"value": "Orange", "confidence": 0.9}},
        })

        result = self.core.handle_htmlui_tab_action(action="memory_run_tool", payload={"values": {
            "tool_action": "wipe_all_memory", "confirm_text": "WIPE",
        }})
        self.assertTrue(result["ok"])
        self.assertEqual(self.redis.lists[key], old)
        self.assertIsNone(self.redis.get("mem:user:webui:fred"))
        cutoff = float(self.redis.get(self.core._MEMORY_HISTORY_ERASED_AT))
        self.redis.lists[key] = old[-2:] + [
            json.dumps({"role": "user", "user_id": "fred", "content": "Imported old fact", "timestamp": cutoff - 1}),
            json.dumps({"role": "user", "user_id": "fred", "content": "New fact"}),
        ]

        with patch.object(self.core, "_llm_extract_observations", return_value={}) as extract:
            result = self.core._process_scope(
                llm_client=object(), platform="webui", history_key=key, scope_id="chat",
                settings={"write_user_memory": False, "write_room_memory": False},
            )

        self.assertEqual(result["processed_messages"], 1)
        self.assertEqual([row["text"] for row in extract.call_args.kwargs["messages"]], ["New fact"])

    def test_recall_defaults_to_current_and_can_include_previous_values(self):
        owner = "mem:user:webui:fred"
        now = time.time()
        doc = self.core.load_memory_doc(self.redis, owner, now=now)
        for value, confidence, changed in (("Blue", 0.99, False), ("Orange", 0.8, True)):
            self.core.merge_observation(doc, {
                "candidate_key": "favorite_color", "value": value, "confidence": confidence,
                "explicit_correction": changed,
            }, min_confidence=0.65, default_ttl_sec=0, allow_new_keys=True, now=now)
        self.core.save_memory_doc(self.redis, owner, doc, now=now)
        values = {"tool_action": "recall_memory", "recall_target": owner, "recall_query": "favorite color"}
        current = self.core.handle_htmlui_tab_action(action="memory_run_tool", payload={"values": values})
        history = self.core.handle_htmlui_tab_action(action="memory_run_tool", payload={
            "values": {**values, "recall_include_history": True},
        })

        self.assertIn("Orange", current["message"])
        self.assertNotIn("Blue", current["message"])
        self.assertIn("Past Favorite color: Blue", history["message"])

    def test_explicit_deadline_preserves_durable_legacy_facts_and_purges_temporary_fact(self):
        now = time.time()
        owner = "mem:user:webui:fred"
        date = datetime.fromtimestamp(now + 3 * 86400).strftime("%Y-%m-%d")
        parsed = {"user_observations": [
            {"user_id": "fred", "candidate_key": "current_project", "value": "Garden", "confidence": 0.9,
             "expires_on": date, "evidence": ["m1"]},
            {"user_id": "fred", "candidate_key": "occupation", "value": "Designer", "confidence": 0.9,
             "expires_on": date, "evidence": ["m2"]},
        ]}
        normalized = self.core._normalize_observation_payload(
            parsed, known_user_ids=["fred"], known_message_ids={"m1", "m2"}, fallback_evidence_id="m2",
            user_messages={
                "m1": {"user_id": "fred", "text": f"The garden is my project until {date}."},
                "m2": {"user_id": "sam", "text": f"Fred is a designer until {date}."},
            },
        )
        temporary, = normalized["user"]
        self.assertEqual(temporary["retention"], "temporary")
        self.redis.set(owner, json.dumps({"facts": {
            "favorite_color": {"value": "Orange", "confidence": 0.9, "ttl_sec": 100, "expires_at": now - 1},
        }}))
        doc = self.core.load_memory_doc(self.redis, owner, now=now)
        self.assertTrue(self.core.merge_observation(
            doc, temporary, min_confidence=0.65, default_ttl_sec=0, allow_new_keys=True, now=now,
        ))
        self.core.save_memory_doc(self.redis, owner, doc, now=now)

        after = temporary["expires_at"] + 1
        self.assertEqual(set(self.core.load_memory_doc(self.redis, owner, now=after)["facts"]), {"favorite_color"})
        self.assertIn("current_project", json.loads(self.redis.get(owner))["facts"])
        self.core._run_memory_consolidation(self.redis, {}, now_ts=after)
        self.assertEqual(set(json.loads(self.redis.get(owner))["facts"]), {"favorite_color"})

    def test_review_confirms_archives_and_forgets_without_remerging_older_aliases(self):
        now = time.time()
        old = now - 100 * 86400
        owner = "mem:user:webui:fred"
        scope = self.core._memory_core_ui_scope_token("user", "webui", "fred")
        self.core.save_memory_doc(self.redis, owner, {
            "last_updated": old,
            "facts": {
                key: {"value": value, "confidence": 0.9, "updated_at": old}
                for key, value in {"occupation": "Designer", "age": 47, "daily_routine": "Evening walks",
                                   "favorite_color": "Orange"}.items()
            },
        })
        alias = self.core.load_memory_doc(self.redis, owner)
        payload = self.core.get_htmlui_tab_data()["ui"]
        review = [form for form in payload["item_forms"] if form["group"] == "memory_review"]
        self.assertEqual({form["title"] for form in review}, {"Occupation", "Age", "Daily routine"})
        self.assertEqual({action["label"] for action in review[0]["actions"]}, {"Confirm", "Archive", "Forget"})
        for action, key in (("memory_confirm_fact", "occupation"), ("memory_archive_fact", "age"),
                            ("memory_forget_fact", "daily_routine")):
            self.assertTrue(self.core.handle_htmlui_tab_action(
                action=action, payload={"id": scope, "values": {"review_key": key}},
            )["ok"])

        doc = self.core.load_memory_doc(self.redis, owner)
        self.assertEqual(set(doc["facts"]), {"occupation", "favorite_color"})
        self.assertGreater(doc["facts"]["occupation"]["last_confirmed_at"], old)
        self.assertEqual([row["reason"] for row in doc["retired_facts"]], ["archived"])
        self.assertEqual(self.core.merge_doc_facts(doc, alias, min_confidence=0.0, now=now), 0)

    def test_commitment_completion_matches_exact_scope_and_keeps_old_items_out_of_unrelated_replies(self):
        now = time.time()
        owner = "mem:user:webui:fred"
        initial = {
            "id": "old-open", "summary": "Order a replacement hallway bulb", "kind": "commitment",
            "occurred_at": now - 90 * 86400, "salience": 0.92, "status": "open", "evidence": ["start"],
        }
        second = {**initial, "id": "second-open", "summary": "Set up the garden timer"}
        self.core._memory_store_episodes(
            self.redis, owner, [initial, second], min_salience=0.7, max_items=40, now_ts=now,
        )
        episodes = self.core._memory_load_episodes(self.redis, owner)
        self.assertFalse(self.core._hydra_memory_relevant_episodes(episodes, query_text="What time is it?", max_items=3))
        self.assertTrue(self.core._hydra_memory_relevant_episodes(episodes, query_text="hallway bulb", max_items=3))
        result = self.core._normalize_observation_payload(
            {"user_episodes": [{
                "user_id": "fred", "existing_episode_id": "old-open", "status": "completed",
                "kind": "outcome", "summary": "The hall light works again", "outcome": "Installed the bulb",
                "evidence": ["done"], "salience": 0.5,
            }]},
            known_user_ids=["fred"], known_message_ids={"done"}, fallback_evidence_id="done",
            user_messages={"done": {"user_id": "fred"}},
            open_commitments={"users": {"fred": [initial, second]}},
        )
        self.core._memory_store_episodes(
            self.redis, owner, result["user_episodes"], min_salience=0.7, max_items=40, now_ts=now,
        )
        scope = self.core._memory_core_ui_scope_token("user", "webui", "fred")
        ui = self.core.get_htmlui_tab_data()["ui"]
        self.assertTrue(any(item.get("save_action") == "memory_complete_commitment" for item in ui["item_forms"]))
        self.assertTrue(self.core.handle_htmlui_tab_action(
            action="memory_complete_commitment", payload={"id": scope, "values": {"commitment_id": "second-open"}},
        )["ok"])
        episodes = self.core._memory_load_episodes(self.redis, owner)
        self.assertEqual({item["id"]: item["status"] for item in episodes}, {"old-open": "completed", "second-open": "completed"})
        self.assertFalse(self.core._memory_open_loops(episodes))


if __name__ == "__main__":
    unittest.main()
