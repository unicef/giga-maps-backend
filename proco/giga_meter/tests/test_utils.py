"""
End-to-end checks that the Giga Meter master-data loaders (which call data_sources.utils.parse_row)
accept timezone-aware timestamps from Delta Sharing (TECH-11778 step 1a).

The Giga Meter models are unmanaged, so their tables do not exist in the test database: the
country lookup, version bookkeeping and bulk_create are mocked, and the loader's real row parsing
runs. SimpleTestCase makes any unmocked query fail the test.
"""
import datetime
from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase

import pandas as pd
import pytz
from delta_sharing.reader import DeltaSharingReader

from proco.giga_meter import models as giga_meter_models
from proco.giga_meter import utils as giga_meter_utilities
from proco.giga_meter.facility_types import HEALTH_CONFIG

UTC_10 = datetime.datetime(2026, 1, 1, 10, 0, tzinfo=pytz.UTC)
UTC_0130_NEXT_DAY = datetime.datetime(2026, 1, 2, 1, 30, tzinfo=pytz.UTC)


def country_lookup(country):
    queryset = MagicMock()
    queryset.first.return_value = country
    return patch.object(giga_meter_models.GigaMeter_Country.objects, 'filter', return_value=queryset)


class GigaMeterSchoolMasterTimezoneTestCase(SimpleTestCase):

    def setUp(self):
        self.country = giga_meter_models.GigaMeter_Country(id=1, name='Brazil', code='BR', iso3_format='BRA')
        self.fields = [f.name for f in giga_meter_models.GigaMeter_SchoolMasterData._meta.get_fields()]

    def _sync(self, frame):
        model = giga_meter_models.GigaMeter_SchoolMasterData
        with country_lookup(self.country), \
                patch.object(model, 'get_last_version', return_value=None), \
                patch.object(model, 'set_last_version'), \
                patch.object(model.objects, 'bulk_create') as bulk_create, \
                patch('delta_sharing.get_table_version', return_value=1), \
                patch('delta_sharing.load_table_changes_as_pandas', return_value=frame):
            giga_meter_utilities.sync_school_master_data('profile.share', 'share', 'school-master', 'BRA',
                                                         self.fields)
        return [row for call in bulk_create.call_args_list for row in call[0][0]]

    def test_naive_and_aware_ingestion_timestamps_are_stored_as_utc(self):
        frame = pd.DataFrame({
            'school_id_giga': ['gm-naive', 'gm-aware'],
            'school_name': ['Escuela Uno', 'Escuela Dos'],
            'school_location_ingestion_timestamp': [
                pd.Timestamp('2026-01-01 10:00:00'), pd.Timestamp('2026-01-01 22:30:00'),
            ],
            'connectivity_govt_ingestion_timestamp': pd.Series(
                [pd.NaT, pd.Timestamp('2026-01-01 10:00:00', tz='UTC')], dtype='datetime64[ns, UTC]',
            ),
            'connectivity_RT_ingestion_timestamp': pd.Series(
                [pd.Timestamp('2026-01-01 07:00:00-03:00'), pd.Timestamp('2026-01-01 22:30:00-03:00')],
            ),
            DeltaSharingReader._change_type_col_name(): ['insert', 'insert'],
            DeltaSharingReader._commit_version_col_name(): [1, 1],
            DeltaSharingReader._commit_timestamp_col_name(): [1767225600000, 1767225600000],
        })

        rows = {row.school_id_giga: row for row in self._sync(frame)}

        naive = rows['gm-naive']
        self.assertEqual(naive.school_location_ingestion_timestamp, UTC_10)
        self.assertIsNone(naive.connectivity_govt_ingestion_timestamp)
        self.assertEqual(naive.connectivity_RT_ingestion_timestamp, UTC_10)

        aware = rows['gm-aware']
        self.assertEqual(aware.school_location_ingestion_timestamp,
                         datetime.datetime(2026, 1, 1, 22, 30, tzinfo=pytz.UTC))
        self.assertEqual(aware.connectivity_govt_ingestion_timestamp, UTC_10)
        self.assertEqual(aware.connectivity_RT_ingestion_timestamp, UTC_0130_NEXT_DAY)


class GigaMeterHealthMasterTimezoneTestCase(SimpleTestCase):

    def test_health_rows_with_aware_timestamps_load(self):
        country = giga_meter_models.GigaMeter_Country(id=1, name='Gambia', code='GM', iso3_format='GMB')
        model = HEALTH_CONFIG.intermediate_model
        fields = [f.name for f in model._meta.get_fields()]
        frame = pd.DataFrame({
            'health_id_giga': ['hf-1', 'hf-2'],
            'facility_name': ['Clinic A', 'Clinic B'],
            # Not Health Master fields: dropped by the loader, parse_row must not trip on them
            'timestamp': [pd.Timestamp('2026-01-01 22:30:00-03:00'), pd.Timestamp('2026-01-01 10:00:00', tz='UTC')],
            DeltaSharingReader._change_type_col_name(): ['insert', 'delete'],
            DeltaSharingReader._commit_version_col_name(): [1, 1],
            DeltaSharingReader._commit_timestamp_col_name(): [1767225600000, 1767225600000],
        })

        with country_lookup(country), \
                patch.object(model, 'get_last_version', return_value=None), \
                patch.object(model, 'set_last_version'), \
                patch.object(model.objects, 'bulk_create') as bulk_create, \
                patch('delta_sharing.get_table_version', return_value=1), \
                patch('delta_sharing.load_table_changes_as_pandas', return_value=frame):
            giga_meter_utilities.sync_master_data(HEALTH_CONFIG, 'profile.share', 'share', 'health-master',
                                                  'GMB', fields)

        rows = [row for call in bulk_create.call_args_list for row in call[0][0]]
        self.assertEqual(sorted(row.health_id_giga for row in rows), ['hf-1', 'hf-2'])
