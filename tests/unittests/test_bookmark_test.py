import importlib.util
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch


class TestBookmarkIntegrationSetup(unittest.TestCase):
    def test_manipulated_streams_are_shared_across_test_instances(self):
        tester_module = types.ModuleType("tap_tester")
        tester_module.__path__ = []
        suite_module = types.ModuleType("tap_tester.base_suite_tests")
        suite_module.__path__ = []
        bookmark_module = types.ModuleType("tap_tester.base_suite_tests.bookmark_test")
        bookmark_module.BookmarkTest = type("BookmarkTest", (), {})
        base_module = types.ModuleType("base")
        base_module.ServiceNowBaseTest = type("ServiceNowBaseTest", (), {})
        path = Path(__file__).resolve().parents[1] / "test_bookmark.py"
        spec = importlib.util.spec_from_file_location("servicenow_bookmark_test", path)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {
            "base": base_module,
            "tap_tester": tester_module,
            "tap_tester.base_suite_tests": suite_module,
            "tap_tester.base_suite_tests.bookmark_test": bookmark_module,
        }):
            spec.loader.exec_module(module)
        bookmarks = module.ServiceNowBookMarkTest().calculate_new_bookmarks()
        another_test = module.ServiceNowBookMarkTest()
        self.assertEqual(another_test.manipulated_streams, set(bookmarks))
        self.assertTrue(another_test.manipulated_streams)
