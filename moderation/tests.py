from datetime import datetime, timedelta, timezone as dt_tz
from unittest.mock import MagicMock, patch

from django.test import TestCase

from moderation.models import SYNC_OVERLAP, SyncMetadata
from moderation.utils.update_csdb import sync_form_type
from moderation.views import sync_odk_to_csdb


class SyncFormTypeTest(TestCase):

    def test_returns_false_for_unknown_resource_type(self):
        result = sync_form_type("unknown_type")
        self.assertFalse(result)

    @patch("moderation.utils.update_csdb.get_edited_updated_all_submissions")
    @patch("moderation.utils.update_csdb.get_dynamic_filter_query", return_value="$filter=...")
    def test_returns_true_and_calls_resync_on_success(self, mock_filter, mock_client_cls):
        mock_client = MagicMock()
        mock_client.get_edited_updated_submissions.return_value = []
        mock_client_cls.return_value = mock_client

        # sync_form_type reads the resync function from _FORM_SYNC_CONFIG, which
        # is built at import, so patch the entry rather than the module name.
        mock_resync = MagicMock()
        with patch.dict(
            "moderation.utils.update_csdb._FORM_SYNC_CONFIG",
            {"settlement": ("Settlement Form", mock_resync)},
        ):
            result = sync_form_type("settlement")

        self.assertTrue(result)
        mock_resync.assert_called_once_with([])

    @patch("moderation.utils.update_csdb.get_edited_updated_all_submissions")
    @patch("moderation.utils.update_csdb.get_dynamic_filter_query", return_value="$filter=...")
    def test_passes_correct_form_id_for_each_type(self, mock_filter, mock_client_cls):
        mock_client = MagicMock()
        mock_client.get_edited_updated_submissions.return_value = []
        mock_client_cls.return_value = mock_client

        from moderation.utils.update_csdb import _FORM_SYNC_CONFIG
        from moderation.utils.form_mapping import corestack

        for resource_type, (form_key, _) in _FORM_SYNC_CONFIG.items():
            mock_client.get_edited_updated_submissions.reset_mock()
            sync_form_type(resource_type)
            call_kwargs = mock_client.get_edited_updated_submissions.call_args[1]
            self.assertEqual(
                call_kwargs["form_id"],
                corestack[form_key],
                msg=f"Wrong form_id for resource_type='{resource_type}'",
            )

    @patch("moderation.utils.update_csdb.get_edited_updated_all_submissions")
    @patch("moderation.utils.update_csdb.get_dynamic_filter_query", return_value="$filter=...")
    def test_returns_false_and_does_not_raise_on_odk_error(self, mock_filter, mock_client_cls):
        mock_client_cls.side_effect = Exception("ODK connection refused")

        result = sync_form_type("settlement")

        self.assertFalse(result)

    @patch("moderation.utils.update_csdb.get_edited_updated_all_submissions")
    @patch("moderation.utils.update_csdb.get_dynamic_filter_query", return_value="$filter=...")
    def test_does_not_update_sync_metadata(self, mock_filter, mock_client_cls):
        mock_client = MagicMock()
        mock_client.get_edited_updated_submissions.return_value = []
        mock_client_cls.return_value = mock_client

        with patch("moderation.models.SyncMetadata.objects") as mock_meta:
            sync_form_type("settlement")
            mock_meta.update.assert_not_called()
            mock_meta.filter.assert_not_called()


class SyncOdkToCsdbCursorTest(TestCase):
    STARTED_AT = datetime(2026, 1, 10, 10, 0, tzinfo=dt_tz.utc)
    PREVIOUS = datetime(2026, 1, 9, 10, 0, tzinfo=dt_tz.utc)

    def setUp(self):
        SyncMetadata.objects.update_or_create(
            sync_type="odk_sync", defaults={"last_synced_at": self.PREVIOUS}
        )
        self.now = self.STARTED_AT
        self.checker_result = {"Settlement Form": {"is_updated": True}}

        def fetch(_client):
            self.now += timedelta(minutes=1)  # the fetch takes a while
            return tuple([] for _ in range(12))

        for target, kwargs in (
            ("moderation.views.timezone.now", {"side_effect": lambda: self.now}),
            ("moderation.views.sync_odk_data", {"side_effect": fetch}),
        ):
            patcher = patch(target, **kwargs)
            patcher.start()
            self.addCleanup(patcher.stop)

        patcher = patch("moderation.views.ODKSubmissionsChecker")
        patcher.start().return_value.process.side_effect = (
            lambda mode: self.checker_result
        )
        self.addCleanup(patcher.stop)

    def _cursor(self):
        return SyncMetadata.objects.get(sync_type="odk_sync").last_synced_at

    def test_cursor_is_set_from_sync_start_with_overlap(self):
        sync_odk_to_csdb()
        self.assertEqual(self._cursor(), self.STARTED_AT - SYNC_OVERLAP)

    def test_cursor_not_advanced_when_a_form_fails(self):
        self.checker_result["Well Form"] = {"error": "timeout"}
        sync_odk_to_csdb()
        self.assertEqual(self._cursor(), self.PREVIOUS)

    def test_feedback_form_failure_does_not_block_cursor(self):
        self.checker_result["agri analysis feedback form"] = {"error": "timeout"}
        sync_odk_to_csdb()
        self.assertEqual(self._cursor(), self.STARTED_AT - SYNC_OVERLAP)

    def test_cursor_not_advanced_when_saving_fails(self):
        with patch(
            "moderation.views.resync_settlement", side_effect=ValueError("bad row")
        ):
            with self.assertRaises(ValueError):
                sync_odk_to_csdb()
        self.assertEqual(self._cursor(), self.PREVIOUS)
