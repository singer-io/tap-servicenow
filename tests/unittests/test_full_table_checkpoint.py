import copy
import re
import unittest
from unittest.mock import MagicMock, patch

from tap_servicenow.exceptions import ServiceNowForbiddenError, ServiceNowIncompleteSyncError
from tap_servicenow.streams.abstracts import FullTableStream, IncrementalStream


def row(number):
    return {"sys_id": f"{number:032x}", "value": number}


class Table(FullTableStream):
    tap_stream_id = "table"
    key_properties = ["sys_id"]
    replication_method = "FULL_TABLE"
    is_dynamic = True
    path = "table"
    page_size = 2


class Source:
    base_url = "https://example.service-now.com/api/now/table"

    def __init__(self, rows, key="sys_id"):
        self.rows = rows
        self.key = key
        self.requests = []
        self.reject_resume = False

    def filtered(self, params):
        query = params.get("sysparm_query", "")
        match = re.search(rf"{self.key}>([0-9a-f]{{32}})", query)
        if match and self.reject_resume:
            raise ServiceNowForbiddenError("query denied")
        return [r for r in self.rows if not match or r.get(self.key, "") > match.group(1)]

    def get_total_count(self, endpoint, params, headers):
        return len(self.filtered(params))

    def make_request(self, method, endpoint, params, headers, **kwargs):
        self.requests.append(dict(params))
        rows = self.filtered(params)
        offset = params["sysparm_offset"]
        return {"result": rows[offset:offset + params["sysparm_limit"]]}


class TestFullTableCheckpoint(unittest.TestCase):
    def setUp(self):
        self.source = Source([row(n) for n in range(1, 8)])
        self.stream = self.make_stream()
        self.transformer = MagicMock()
        self.transformer.transform.side_effect = lambda record, *_: record
        self.states = []
        self.records = []
        self.patches = [
            patch("tap_servicenow.streams.abstracts.singer.write_state",
                  side_effect=lambda state: self.states.append(copy.deepcopy(state))),
            patch("tap_servicenow.streams.abstracts.write_record",
                  side_effect=lambda _name, record: self.records.append(copy.deepcopy(record))),
        ]
        for item in self.patches:
            item.start()
            self.addCleanup(item.stop)

    def make_stream(self):
        stream = Table(self.source)
        stream.schema = {"type": "object", "properties": {
            "sys_id": {"type": ["string", "null"]}, "value": {"type": "integer"},
        }}
        stream.metadata = {(): {"selected": True}}
        return stream

    def test_checkpoints_each_page_and_clears_state(self):
        state = {"bookmarks": {"other": {"watermark": 5}}}
        self.stream.sync(state, self.transformer)
        positions = [s["bookmarks"]["table"]["resume_after"] for s in self.states[:-1]]
        self.assertEqual(positions, [row(2)["sys_id"], row(4)["sys_id"], row(6)["sys_id"]])
        self.assertEqual(self.states[-1], {"bookmarks": {"other": {"watermark": 5}}})
        self.assertEqual(state, self.states[-1])
        self.assertEqual(self.records, self.source.rows)

    def test_interruption_resumes_remaining_records(self):
        with patch("tap_servicenow.streams.abstracts.write_record") as write:
            def interrupted(_name, record):
                if record == row(5):
                    raise OSError("interrupted")
                self.records.append(copy.deepcopy(record))
            write.side_effect = interrupted
            with self.assertRaises(OSError):
                self.stream.sync({}, self.transformer)
        saved = copy.deepcopy(self.states[-1])
        self.assertEqual(saved["bookmarks"]["table"]["resume_after"], row(4)["sys_id"])
        self.source.requests.clear()
        self.make_stream().sync(saved, self.transformer)
        self.assertEqual(self.records, self.source.rows)
        self.assertNotIn("bookmarks", saved)
        data_requests = [r for r in self.source.requests if r.get("sysparm_fields") != "sys_id"]
        self.assertEqual([r["sysparm_offset"] for r in data_requests], [0, 2])
        self.assertTrue(all("sys_id>" + row(4)["sys_id"] in r["sysparm_query"]
                            for r in data_requests))

    def test_interruption_resumes_using_named_primary_key(self):
        rows = [{"record_key": f"{number:032x}", "value": number}
                for number in range(1, 8)]
        self.source = Source(rows, key="record_key")
        stream = self.make_stream()
        stream.key_properties = ["record_key"]
        stream.schema["properties"]["record_key"] = {"type": ["string", "null"]}
        del stream.schema["properties"]["sys_id"]

        with patch("tap_servicenow.streams.abstracts.write_record") as write:
            def interrupted(_name, record):
                if record == rows[4]:
                    raise OSError("interrupted")
                self.records.append(copy.deepcopy(record))
            write.side_effect = interrupted
            with self.assertRaises(OSError):
                stream.sync({}, self.transformer)

        saved = copy.deepcopy(self.states[-1])
        self.assertEqual(saved["bookmarks"]["table"]["resume_after"], rows[3]["record_key"])
        self.assertRegex(saved["bookmarks"]["table"]["resume_order"],
                         r"^record_key asc;projection_sha256=[0-9a-f]{64}$")
        self.source.requests.clear()
        stream.sync(saved, self.transformer)
        self.assertEqual(self.records, rows)
        self.assertEqual(saved, {})
        data_requests = [r for r in self.source.requests if r.get("sysparm_fields") != "record_key"]
        self.assertEqual([r["sysparm_offset"] for r in data_requests], [0, 2])
        self.assertTrue(all("record_key>" + rows[3]["record_key"] in r["sysparm_query"]
                            for r in data_requests))

    def test_non_guid_primary_key_falls_back_without_sys_id(self):
        rows = [{"record_key": f"key-{number}", "value": number}
                for number in range(1, 8)]
        self.source = Source(rows, key="record_key")
        stream = self.make_stream()
        stream.key_properties = ["record_key"]
        stream.schema["properties"]["record_key"] = {"type": "string"}
        del stream.schema["properties"]["sys_id"]
        stream.sync({}, self.transformer)
        self.assertEqual(self.records, rows)
        self.assertEqual(self.states, [])

    def test_duplicate_primary_key_falls_back_without_false_pagination_stall(self):
        rows = [{"record_key": "0" * 32, "value": number}
                for number in range(1, 8)]
        self.source = Source(rows, key="record_key")
        stream = self.make_stream()
        stream.key_properties = ["record_key"]
        stream.schema["properties"]["record_key"] = {"type": "string"}
        del stream.schema["properties"]["sys_id"]
        stream.sync({}, self.transformer)
        self.assertEqual(self.records, rows)
        self.assertEqual(self.states, [])

    def test_non_sys_id_full_load_detects_repeated_pages(self):
        rows = [{"record_key": f"key-{number}", "value": number}
                for number in range(1, 8)]
        self.source = Source(rows, key="record_key")
        stream = self.make_stream()
        stream.key_properties = ["record_key"]
        stream.schema["properties"]["record_key"] = {"type": "string"}
        del stream.schema["properties"]["sys_id"]
        self.source.make_request = MagicMock(return_value={"result": rows[:2]})
        with self.assertRaises(ServiceNowIncompleteSyncError):
            stream.sync({}, self.transformer)
        self.assertEqual(self.records, rows[:2])
        self.assertEqual(self.states, [])

    def test_non_sys_id_repeated_page_with_changed_values_is_detected(self):
        rows = [{"record_key": f"{number:032x}", "value": number}
                for number in range(1, 8)]
        self.source = Source(rows, key="record_key")
        stream = self.make_stream()
        stream.key_properties = ["record_key"]
        stream.is_dynamic = False
        stream.schema["properties"]["record_key"] = {"type": "string"}
        del stream.schema["properties"]["sys_id"]
        changed = [dict(record, value=record["value"] + 100) for record in rows[:2]]
        self.source.make_request = MagicMock(side_effect=[
            {"result": rows[:2]}, {"result": changed},
        ])
        with self.assertRaises(ServiceNowIncompleteSyncError):
            stream.sync({}, self.transformer)
        self.assertEqual(self.records, rows[:2])
        self.assertEqual(self.states, [])

    def test_changed_primary_key_invalidates_saved_order(self):
        rows = [dict(row(number), record_key=f"{number:032x}")
                for number in range(1, 8)]
        self.source = Source(rows, key="record_key")
        stream = self.make_stream()
        stream.key_properties = ["record_key"]
        stream.schema["properties"]["record_key"] = {"type": "string"}
        state = {"bookmarks": {"table": {
            "resume_after": row(2)["sys_id"], "resume_order": "sys_id asc",
        }}}
        stream.sync(state, self.transformer)
        self.assertEqual(self.states[0], {})
        self.assertEqual(self.records, rows)
        self.assertEqual(state, {})

    def test_composite_key_full_load_without_sys_id(self):
        rows = [{"first": f"{number:032x}", "second": number}
                for number in range(1, 8)]
        self.source = Source(rows, key="first")
        stream = self.make_stream()
        stream.key_properties = ["first", "second"]
        stream.schema["properties"] = {
            "first": {"type": "string"}, "second": {"type": "integer"},
        }
        stream.sync({}, self.transformer)
        self.assertEqual(self.records, rows)
        self.assertEqual(self.states, [])

    def test_composite_key_detects_repeated_pages_when_values_change(self):
        rows = [{"first": number, "second": number + 10, "value": number}
                for number in range(1, 7)]
        self.source = Source(rows, key="first")
        stream = self.make_stream()
        stream.key_properties = ["first", "second"]
        stream.schema["properties"] = {
            "first": {"type": "integer"}, "second": {"type": "integer"},
            "value": {"type": "integer"},
        }
        changed = [dict(record, value=record["value"] + 100) for record in rows[:2]]
        changed_again = [dict(record, value=record["value"] + 200) for record in rows[:2]]
        self.source.make_request = MagicMock(side_effect=[
            {"result": rows[:2]}, {"result": changed}, {"result": changed_again},
        ])
        with self.assertRaises(ServiceNowIncompleteSyncError):
            stream.sync({}, self.transformer)
        self.assertEqual(self.records, rows[:2])

    def test_composite_key_distinguishes_pages_with_shared_first_key(self):
        rows = [{"first": 1, "second": number} for number in range(1, 5)]
        self.source = Source(rows, key="first")
        stream = self.make_stream()
        stream.key_properties = ["first", "second"]
        stream.schema["properties"] = {
            "first": {"type": "integer"}, "second": {"type": "integer"},
        }
        stream.sync({}, self.transformer)
        self.assertEqual(self.records, rows)

    def test_cross_page_duplicate_retains_key_based_stall_detection(self):
        original_request = self.source.make_request
        data_requests = 0

        def request(method, endpoint, params, headers, **kwargs):
            nonlocal data_requests
            if params.get("sysparm_fields") == "sys_id":
                return original_request(method, endpoint, params, headers, **kwargs)
            data_requests += 1
            return {"result": [dict(row(1), value=data_requests)]}

        self.source.make_request = request
        state = {}
        with self.assertRaises(ServiceNowIncompleteSyncError):
            self.stream.sync(state, self.transformer)
        self.assertEqual(self.states[0]["bookmarks"]["table"]["resume_after"], row(1)["sys_id"])
        self.assertEqual(state, {})
        self.assertEqual(data_requests, 4)

    def test_resume_probe_at_boundary_retains_key_based_stall_detection(self):
        data_requests = 0

        def request(_method, _endpoint, params, _headers, **_kwargs):
            nonlocal data_requests
            if params.get("sysparm_fields") == "sys_id":
                return {"result": [row(2)]}
            data_requests += 1
            return {"result": [dict(row(number), value=data_requests)
                               for number in (1, 2)]}

        self.source.make_request = request
        with self.assertRaises(ServiceNowIncompleteSyncError):
            self.stream.sync({}, self.transformer)
        self.assertEqual(data_requests, 3)
        self.assertEqual(self.states, [])

    def test_resume_probe_error_falls_back_to_full_load(self):
        with patch("tap_servicenow.streams.abstracts.write_record") as write:
            def interrupted(_name, record):
                if record == row(3):
                    raise OSError("interrupted")
            write.side_effect = interrupted
            with self.assertRaises(OSError):
                self.stream.sync({}, self.transformer)
        state = copy.deepcopy(self.states[-1])
        self.states.clear()
        self.records.clear()
        self.source.reject_resume = True
        self.stream.sync(state, self.transformer)
        self.assertEqual(self.records, self.source.rows)
        self.assertEqual(state, {})
        self.assertEqual(self.states, [{}])

    def test_denied_first_resume_probe_does_not_duplicate_first_page(self):
        self.source.reject_resume = True
        self.stream.sync({}, self.transformer)
        self.assertEqual(self.records, self.source.rows)
        self.assertEqual(self.states, [])

    def test_safety_probe_errors_and_approximate_counts_fall_back(self):
        for result in (TimeoutError("timeout"), None, -1, 1):
            with self.subTest(result=result):
                self.source = Source([row(n) for n in range(1, 8)])
                stream = self.make_stream()
                original = self.source.get_total_count

                def count(endpoint, params, headers):
                    if "sys_id>" in params.get("sysparm_query", ""):
                        if isinstance(result, Exception):
                            raise result
                        return result
                    return original(endpoint, params, headers)

                self.source.get_total_count = count
                self.states.clear()
                self.records.clear()
                stream.sync({}, self.transformer)
                self.assertEqual(self.records, self.source.rows)
                self.assertEqual(self.states, [])

    def test_bad_order_or_key_withdraws_existing_checkpoint(self):
        for value in (None, "", 42, row(1)["sys_id"], row(3)["sys_id"]):
            with self.subTest(value=value):
                source = Source([row(n) for n in range(1, 8)])
                self.source = source
                stream = self.make_stream()
                original = source.make_request
                injected = False

                def request(method, endpoint, params, headers, **kwargs):
                    nonlocal injected
                    response = original(method, endpoint, params, headers, **kwargs)
                    if (not injected and params.get("sysparm_fields") != "sys_id"
                            and params["sysparm_offset"] == 2):
                        injected = True
                        response = copy.deepcopy(response)
                        response["result"][1]["sys_id"] = value
                    return response

                source.make_request = request
                self.states.clear()
                self.records.clear()
                state = {}
                stream.sync(state, self.transformer)
                self.assertEqual(self.states[0]["bookmarks"]["table"]["resume_after"], row(2)["sys_id"])
                self.assertEqual(self.states[-1], {})
                self.assertEqual(self.records[-len(source.rows):], source.rows)

    def test_malformed_page_withdraws_checkpoint_and_restarts(self):
        original = self.source.make_request
        injected = False

        def request(method, endpoint, params, headers, **kwargs):
            nonlocal injected
            response = original(method, endpoint, params, headers, **kwargs)
            if (not injected and params.get("sysparm_fields") != "sys_id"
                    and params["sysparm_offset"] == 2):
                injected = True
                return {}
            return response

        self.source.make_request = request
        state = {}
        self.stream.sync(state, self.transformer)
        self.assertEqual(self.states[0]["bookmarks"]["table"]["resume_after"], row(2)["sys_id"])
        self.assertEqual(self.states[-1], {})
        self.assertEqual(self.records[-len(self.source.rows):], self.source.rows)

    def test_invalid_saved_state_is_cleared(self):
        state = {"bookmarks": {"table": {"resume_after": 123, "resume_order": "wrong"}}}
        self.stream.sync(state, self.transformer)
        self.assertEqual(self.states[0], {})
        self.assertEqual(self.records, self.source.rows)
        self.assertEqual(state, {})

    def test_malformed_bookmarks_are_ignored(self):
        for value in (None, [], {"table": "invalid"}, {"table": 42}):
            with self.subTest(value=value):
                self.source = Source([row(n) for n in range(1, 4)])
                stream = self.make_stream()
                state = {"bookmarks": copy.deepcopy(value)}
                original = copy.deepcopy(state)
                self.states.clear()
                self.records.clear()
                stream.sync(state, self.transformer)
                self.assertEqual(state, original)
                self.assertEqual(self.records, self.source.rows)
                self.assertEqual(self.states, [])

    def test_changed_filter_invalidates_saved_position(self):
        self.stream.params["sysparm_query"] = "active=true"
        with patch("tap_servicenow.streams.abstracts.write_record") as write:
            def interrupted(_name, record):
                if record == row(3):
                    raise OSError("interrupted")
            write.side_effect = interrupted
            with self.assertRaises(OSError):
                self.stream.sync({}, self.transformer)
        saved = copy.deepcopy(self.states[-1])
        self.assertIn("filter_sha256=", saved["bookmarks"]["table"]["resume_order"])
        self.assertNotIn("active=true", saved["bookmarks"]["table"]["resume_order"])
        self.states.clear()
        self.records.clear()
        stream = self.make_stream()
        stream.params["sysparm_query"] = "active=false"
        stream.sync(saved, self.transformer)
        self.assertEqual(self.states[0], {})
        self.assertEqual(self.records, self.source.rows)

    def test_changed_projection_invalidates_saved_position(self):
        self.stream.metadata[("properties", "value")] = {"selected": False}
        with patch("tap_servicenow.streams.abstracts.write_record") as write:
            def interrupted(_name, record):
                if record == row(3):
                    raise OSError("interrupted")
            write.side_effect = interrupted
            with self.assertRaises(OSError):
                self.stream.sync({}, self.transformer)
        saved = copy.deepcopy(self.states[-1])
        self.states.clear()
        self.records.clear()
        self.source.requests.clear()
        self.make_stream().sync(saved, self.transformer)
        self.assertEqual(self.states[0], {})
        self.assertEqual(self.records, self.source.rows)
        self.assertTrue(all("sys_id>" not in request.get("sysparm_query", "")
                            for request in self.source.requests
                            if request.get("sysparm_fields") != "sys_id"))

    def test_checkpoint_without_projection_fingerprint_starts_full_load(self):
        saved = {"bookmarks": {"table": {
            "resume_after": row(2)["sys_id"], "resume_order": "sys_id asc",
        }}}
        self.stream.sync(saved, self.transformer)
        self.assertEqual(self.states[0], {})
        self.assertEqual(self.records, self.source.rows)
        self.assertEqual(saved, {})

    def test_single_page_needs_no_resume_probes_or_state(self):
        self.source.rows = [row(1), row(2)]
        self.source.get_total_count = MagicMock(wraps=self.source.get_total_count)
        self.stream.sync({}, self.transformer)
        self.source.get_total_count.assert_called_once()
        self.assertEqual(len(self.source.requests), 1)
        self.assertNotIn("sysparm_query", self.source.requests[0])
        self.assertEqual(self.states, [])

    def test_missing_count_falls_back_without_repeating_count_probe(self):
        self.source.rows = [row(1)]
        self.source.get_total_count = MagicMock(return_value=None)
        self.stream.sync({}, self.transformer)
        self.source.get_total_count.assert_called_once()
        self.assertEqual(self.records, self.source.rows)
        self.assertEqual(self.states, [])
        self.assertTrue(all("sysparm_query" not in request for request in self.source.requests))

    def test_selecting_full_table_child_invalidates_parent_checkpoint(self):
        with patch("tap_servicenow.streams.abstracts.write_record") as write:
            def interrupted(_name, record):
                if record == row(3):
                    raise OSError("interrupted")
            write.side_effect = interrupted
            with self.assertRaises(OSError):
                self.stream.sync({}, self.transformer)
        saved = copy.deepcopy(self.states[-1])
        self.states.clear()
        self.records.clear()
        child = self.make_stream()
        child.sync = MagicMock()
        stream = self.make_stream()
        stream.child_to_sync = [child]
        stream.sync(saved, self.transformer)
        self.assertEqual(self.states, [{}])
        self.assertEqual(self.records, self.source.rows)
        self.assertEqual(child.sync.call_count, len(self.source.rows))
        self.assertEqual(saved, {})

    def test_declared_child_without_selection_prevents_checkpoint(self):
        self.stream.children = ["child"]
        self.stream.sync({}, self.transformer)
        self.assertEqual(self.records, self.source.rows)
        self.assertEqual(self.states, [])

    def test_full_table_child_runs_without_parent_checkpoint(self):
        child = self.make_stream()
        child.tap_stream_id = "child"
        def child_sync(state, **_):
            state["bookmarks"]["other"]["watermark"] = 2
            state["child_progress"] = True
        child.sync = MagicMock(side_effect=child_sync)
        self.stream.child_to_sync = [child]
        state = {"bookmarks": {"other": {"watermark": 1}}}
        self.stream.sync(state, self.transformer)
        self.assertEqual(child.sync.call_count, len(self.source.rows))
        self.assertEqual(self.states, [])
        self.assertEqual(state["bookmarks"]["other"]["watermark"], 2)

    def test_incremental_descendant_makes_stream_ineligible(self):
        child = MagicMock(spec=IncrementalStream)
        self.stream.child_to_sync = [child]
        self.stream.sync({}, self.transformer)
        self.assertEqual(self.states, [])
        self.assertTrue(all("sysparm_query" not in request for request in self.source.requests))

    def test_custom_child_sync_makes_stream_ineligible(self):
        class CustomChild(Table):
            def sync(self, state, transformer, parent_obj=None):
                return 0

        self.stream.child_to_sync = [CustomChild(self.source)]
        self.stream.sync({}, self.transformer)
        self.assertEqual(self.states, [])
        self.assertTrue(all("sysparm_query" not in request for request in self.source.requests))

    def test_ineligible_streams_do_not_checkpoint(self):
        for case in ("unselected", "child", "unsupported_type", "special_read",
                     "composite_key", "no_primary_key", "invalid_key_name",
                     "key_metadata_mismatch", "escaped_filter", "existing_order"):
            with self.subTest(case=case):
                self.source = Source([row(n) for n in range(1, 5)])
                stream = self.make_stream()
                if case == "unselected":
                    stream.metadata[()]["selected"] = False
                elif case == "child":
                    stream.parent = "parent"
                elif case == "unsupported_type":
                    stream.schema["properties"]["sys_id"]["type"] = "integer"
                elif case == "special_read":
                    stream.is_dynamic = False
                elif case == "composite_key":
                    stream.key_properties = ["sys_id", "other"]
                elif case == "no_primary_key":
                    stream.key_properties = []
                elif case == "invalid_key_name":
                    stream.key_properties = ["sys_id^NQactive=true"]
                elif case == "key_metadata_mismatch":
                    stream.metadata[()]["table-key-properties"] = ["other_key"]
                elif case == "escaped_filter":
                    stream.params["sysparm_query"] = "name=a^^b"
                else:
                    stream.params["sysparm_query"] = "ORDERBYname"
                self.states.clear()
                stream.sync({}, self.transformer)
                self.assertEqual(self.states, [])
                expected_query = stream.params.get("sysparm_query")
                self.assertTrue(all(request.get("sysparm_query") == expected_query
                                    for request in self.source.requests))

    def test_unselected_stream_does_not_clear_saved_state(self):
        self.stream.metadata[()]["selected"] = False
        state = {"bookmarks": {"table": {"resume_after": row(2)["sys_id"],
                                         "resume_order": "sys_id asc"}}}
        original = copy.deepcopy(state)
        self.stream.sync(state, self.transformer)
        self.assertEqual(state, original)
        self.assertEqual(self.states, [])

    def test_data_request_failure_preserves_last_checkpoint(self):
        original = self.source.make_request

        def request(method, endpoint, params, headers, **kwargs):
            if params.get("sysparm_fields") != "sys_id" and params["sysparm_offset"] == 2:
                raise TimeoutError("data request timed out")
            return original(method, endpoint, params, headers, **kwargs)

        self.source.make_request = request
        state = {}
        with self.assertRaises(TimeoutError):
            self.stream.sync(state, self.transformer)
        self.assertEqual(state["bookmarks"]["table"]["resume_after"], row(2)["sys_id"])
        self.assertEqual(state, self.states[-1])

    def test_query_distributes_cursor_across_nq_branches(self):
        self.stream.key_properties = ["record_key"]
        self.stream.params["sysparm_query"] = "a=1^ORa=2^NQb=3"
        cursor = row(2)["sys_id"]
        self.assertEqual(
            self.stream._checkpoint_query(cursor),
            f"a=1^ORa=2^record_key>{cursor}^NQb=3^record_key>{cursor}^ORDERBYrecord_key",
        )


if __name__ == "__main__":
    unittest.main()
