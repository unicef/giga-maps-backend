"""
End-to-end checks that every loader using parse_row / parse_row_safe accepts timezone-aware
timestamps from Delta Sharing (TECH-11778 step 1a), and still stores naive ones as UTC wall time.

Only the Delta Sharing client is mocked; the real loader functions write to the test database.
"""
import datetime
from unittest.mock import MagicMock, patch

from django.test import TestCase

import pandas as pd
import pytz
from delta_sharing.reader import DeltaSharingReader

from proco.data_sources import models as sources_models
from proco.data_sources import utils as sources_utilities
from proco.data_sources.management.commands import data_loss_recovery_for_qos as qos_version_recovery
from proco.data_sources.management.commands import data_loss_recovery_for_qos_dates as qos_dates_recovery
from proco.data_sources.management.commands import \
    data_loss_recovery_for_school_master_version as school_master_version_recovery
from proco.locations.tests.factories import CountryFactory
from proco.schools.tests.factories import SchoolFactory

CHANGE_TYPE = DeltaSharingReader._change_type_col_name()
COMMIT_VERSION = DeltaSharingReader._commit_version_col_name()
COMMIT_TIMESTAMP = DeltaSharingReader._commit_timestamp_col_name()

# The same instant written three ways, plus a late evening in UTC-3 that is the next day in UTC
NAIVE_10_UTC = pd.Timestamp('2026-01-01 10:00:00')
AWARE_10_UTC = pd.Timestamp('2026-01-01 10:00:00', tz='UTC')
AWARE_07_MINUS_3 = pd.Timestamp('2026-01-01 07:00:00-03:00')
AWARE_2230_MINUS_3 = pd.Timestamp('2026-01-01 22:30:00-03:00')

UTC_10 = datetime.datetime(2026, 1, 1, 10, 0, tzinfo=pytz.UTC)
UTC_0130_NEXT_DAY = datetime.datetime(2026, 1, 2, 1, 30, tzinfo=pytz.UTC)


def qos_frame(school_giga_id, timestamps, version=1):
    count = len(timestamps)
    return pd.DataFrame({
        'school_id_giga': [school_giga_id] * count,
        'timestamp': timestamps,
        'date': ['2026-01-01'] * count,
        'speed_download': [10.0] * count,
        CHANGE_TYPE: ['insert'] * count,
        COMMIT_VERSION: [version] * count,
        COMMIT_TIMESTAMP: [1767225600000] * count,
    })


def school_master_frame(school_giga_id, location_ts, govt_ts, rt_ts):
    return pd.DataFrame({
        'school_id_giga': [school_giga_id],
        'school_name': ['Escuela Uno'],
        'school_id_govt': ['GOVT-1'],
        'latitude': [1.0],
        'longitude': [1.0],
        'school_location_ingestion_timestamp': pd.Series([location_ts]),
        'connectivity_govt_ingestion_timestamp': pd.Series([govt_ts]),
        'connectivity_RT_ingestion_timestamp': pd.Series([rt_ts]),
        CHANGE_TYPE: ['insert'],
        COMMIT_VERSION: [1],
        COMMIT_TIMESTAMP: [1767225600000],
    })


def mocked_qos_share(table_name):
    table = MagicMock()
    table.name = table_name
    return [
        patch.object(sources_utilities.ProcoSharingClient, 'get_share', return_value=MagicMock()),
        patch.object(sources_utilities.ProcoSharingClient, 'get_schema', return_value=MagicMock()),
        patch.object(sources_utilities.ProcoSharingClient, 'list_tables', return_value=[table]),
    ]


class QoSLoaderTimezoneTestCase(TestCase):
    """data_sources.utils.load_qos_data_source_response_to_model (beat: QoS load)."""

    def setUp(self):
        self.country = CountryFactory(iso3_format='KEN')
        self.school = SchoolFactory(country=self.country, giga_id_school='qos-school-1')

    def _load(self, frames):
        patches = mocked_qos_share('KEN') + [
            # Loader pulls versions 0..current: one frame per version
            patch('delta_sharing.get_table_version', return_value=len(frames) - 1),
            patch('delta_sharing.load_table_changes_as_pandas', side_effect=frames),
        ]
        for p in patches:
            p.start()
        try:
            sources_utilities.load_qos_data_source_response_to_model({})
        finally:
            for p in patches:
                p.stop()

    def test_naive_timestamp_is_stored_as_utc_wall_time(self):
        self._load([qos_frame('qos-school-1', [NAIVE_10_UTC])])

        row = sources_models.QoSData.objects.get(school=self.school)
        self.assertEqual(row.timestamp, UTC_10)

    def test_aware_timestamps_are_stored_as_the_same_utc_instant(self):
        self._load([
            qos_frame('qos-school-1', [AWARE_2230_MINUS_3]),
            qos_frame('qos-school-1', [AWARE_10_UTC]),
        ])

        timestamps = list(
            sources_models.QoSData.objects.filter(school=self.school).order_by('timestamp')
            .values_list('timestamp', flat=True),
        )
        self.assertEqual(timestamps, [UTC_10, UTC_0130_NEXT_DAY])

    def test_naive_and_aware_forms_of_one_instant_update_a_single_row(self):
        # (school, timestamp) is the update key: the three forms must match the same row
        self._load([
            qos_frame('qos-school-1', [NAIVE_10_UTC]),
            qos_frame('qos-school-1', [AWARE_10_UTC]),
            qos_frame('qos-school-1', [AWARE_07_MINUS_3]),
        ])

        rows = sources_models.QoSData.objects.filter(school=self.school)
        self.assertEqual(rows.count(), 1)
        self.assertEqual(rows.first().timestamp, UTC_10)
        self.assertEqual(rows.first().version, 2)

    def test_aware_rows_do_not_abort_the_country_load(self):
        # Before step 1a, an aware version raised TypeError and the loader skipped the rest of the country
        self._load([
            qos_frame('qos-school-1', [AWARE_2230_MINUS_3]),
            qos_frame('qos-school-1', [NAIVE_10_UTC]),
        ])

        self.assertEqual(sources_models.QoSData.objects.filter(school=self.school).count(), 2)


class QoSRecoveryCommandsTimezoneTestCase(TestCase):
    """data_loss_recovery_for_qos and data_loss_recovery_for_qos_dates management commands."""

    def setUp(self):
        self.country = CountryFactory(iso3_format='MNG')
        self.school = SchoolFactory(country=self.country, giga_id_school='qos-school-2')

    def _recover_version(self, version, frame):
        patches = mocked_qos_share('MNG') + [
            patch('delta_sharing.get_table_version', return_value=version),
            patch('delta_sharing.load_table_changes_as_pandas', return_value=frame),
        ]
        for p in patches:
            p.start()
        try:
            qos_version_recovery.load_qos_data_source_response_to_model(version, self.country)
        finally:
            for p in patches:
                p.stop()

    def test_version_recovery_stores_aware_timestamp_as_utc(self):
        self._recover_version(3, qos_frame('qos-school-2', [AWARE_2230_MINUS_3], version=3))

        row = sources_models.QoSData.objects.get(school=self.school)
        self.assertEqual(row.timestamp, UTC_0130_NEXT_DAY)
        self.assertEqual(row.version, 3)

    def test_version_recovery_finds_higher_version_by_instant(self):
        # The command skips a row when a higher version exists for the same school and timestamp
        sources_models.QoSData.objects.create(
            school=self.school, country=self.country, school_id_giga='qos-school-2', timestamp=UTC_10,
            date=datetime.date(2026, 1, 1), version=5, speed_download=99.0,
        )

        self._recover_version(3, qos_frame('qos-school-2', [AWARE_07_MINUS_3], version=3))

        rows = sources_models.QoSData.objects.filter(school=self.school)
        self.assertEqual(rows.count(), 1)
        self.assertEqual(rows.first().version, 5)
        self.assertEqual(rows.first().speed_download, 99.0)

    @patch('delta_sharing.load_as_pandas')
    def test_date_recovery_stores_naive_and_aware_timestamps_as_utc(self, mock_load_as_pandas):
        mock_load_as_pandas.return_value = qos_frame('qos-school-2', [NAIVE_10_UTC, AWARE_2230_MINUS_3])

        qos_dates_recovery.load_qos_data_source_response_to_model(self.country, datetime.date(2026, 1, 1))

        timestamps = list(
            sources_models.QoSData.objects.filter(school=self.school).order_by('timestamp')
            .values_list('timestamp', flat=True),
        )
        self.assertEqual(timestamps, [UTC_10, UTC_0130_NEXT_DAY])


class SchoolMasterLoaderTimezoneTestCase(TestCase):
    """data_sources.utils.sync_school_master_data and data_loss_recovery_for_school_master_version."""

    def setUp(self):
        self.country = CountryFactory(iso3_format='BRA')
        self.fields = [f.name for f in sources_models.SchoolMasterData._meta.get_fields()]

    def _sync(self, frame):
        with patch('delta_sharing.get_table_version', return_value=1), \
                patch('delta_sharing.load_table_changes_as_pandas', return_value=frame):
            sources_utilities.sync_school_master_data(
                'profile.share', 'share', 'school-master', 'BRA', {}, [], self.fields,
            )

    def assert_ingestion_timestamps(self, school_giga_id, location, govt, rt):
        row = sources_models.SchoolMasterData.objects.get(school_id_giga=school_giga_id)
        self.assertEqual(row.school_location_ingestion_timestamp, location)
        self.assertEqual(row.connectivity_govt_ingestion_timestamp, govt)
        self.assertEqual(row.connectivity_RT_ingestion_timestamp, rt)

    def test_new_school_with_naive_timestamps_is_unchanged(self):
        self._sync(school_master_frame('sm-new', NAIVE_10_UTC, NAIVE_10_UTC, pd.NaT))

        self.assert_ingestion_timestamps('sm-new', UTC_10, UTC_10, None)

    def test_new_school_with_aware_timestamps_is_stored_as_utc(self):
        rt_missing = pd.Series([pd.NaT], dtype='datetime64[ns, UTC]')[0]
        self._sync(school_master_frame('sm-new', AWARE_2230_MINUS_3, AWARE_10_UTC, rt_missing))

        self.assert_ingestion_timestamps('sm-new', UTC_0130_NEXT_DAY, UTC_10, None)

    def test_existing_school_with_aware_timestamps_goes_through_review_check(self):
        # has_changes_for_review reads connectivity_RT_ingestion_timestamp before parse_row
        SchoolFactory(country=self.country, giga_id_school='sm-existing')

        self._sync(school_master_frame('sm-existing', AWARE_10_UTC, AWARE_07_MINUS_3, AWARE_2230_MINUS_3))

        self.assert_ingestion_timestamps('sm-existing', UTC_10, UTC_10, UTC_0130_NEXT_DAY)
        self.assertIsNotNone(sources_models.SchoolMasterData.objects.get(school_id_giga='sm-existing').school_id)

    @patch('delta_sharing.load_as_pandas')
    def test_version_recovery_stores_aware_timestamps_as_utc(self, mock_load_as_pandas):
        mock_load_as_pandas.return_value = school_master_frame(
            'sm-recovered', AWARE_2230_MINUS_3, NAIVE_10_UTC, AWARE_10_UTC,
        )

        school_master_version_recovery.sync_school_master_data(self.country, self.fields, 7)

        self.assert_ingestion_timestamps('sm-recovered', UTC_0130_NEXT_DAY, UTC_10, UTC_10)


class HealthMasterLoaderTimezoneTestCase(TestCase):
    """data_sources.utils.sync_health_data: parse_row for inserts, parse_row_safe for deletes."""

    def setUp(self):
        from proco.entities.models import Entity, EntityType

        self.country = CountryFactory(iso3_format='GMB')
        entity_type, _ = EntityType.objects.get_or_create(
            code='health', name='Health Facility',
            master_data_model='data_sources.HealthEntityMasterIntermediateData', detail_model='entities.HealthEntity',
        )
        Entity.objects.create(entity_type=entity_type, giga_id='hf-delete', name='Clinic B', country=self.country)
        self.fields = [f.name for f in sources_models.HealthEntityMasterIntermediateData._meta.get_fields()]

    def test_insert_and_delete_rows_with_aware_timestamps_load(self):
        frame = pd.DataFrame({
            'health_id_giga': ['hf-insert', 'hf-delete'],
            'facility_name': ['Clinic A', 'Clinic B'],
            # Not Health Master model fields: the loader drops them, parse_row must not trip on them
            'timestamp': [AWARE_2230_MINUS_3, AWARE_10_UTC],
            'school_location_ingestion_timestamp': [AWARE_10_UTC, AWARE_07_MINUS_3],
            CHANGE_TYPE: ['insert', 'delete'],
            COMMIT_VERSION: [1, 1],
            COMMIT_TIMESTAMP: [1767225600000, 1767225600000],
        })

        frame, cols_to_delete = sources_utilities.sort_and_modify_dataframe(
            frame, self.fields, {}, 1, self.country, 'GMB', None,
        )
        sources_utilities.sync_health_data(frame, cols_to_delete, self.country, [])

        rows = sources_models.HealthEntityMasterIntermediateData.objects
        self.assertEqual(rows.get(health_id_giga='hf-insert').status, rows.model.ROW_STATUS_DRAFT)
        self.assertEqual(
            rows.get(health_id_giga='hf-delete').status, rows.model.ROW_STATUS_DELETED_PUBLISHED,
        )
