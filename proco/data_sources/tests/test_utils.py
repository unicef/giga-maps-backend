from unittest.mock import MagicMock, patch
import pandas as pd
from django.test import TestCase

from proco.data_sources import models as sources_models
from proco.data_sources import utils as sources_utilities
from proco.schools.tests.factories import SchoolFactory
from proco.utils.tests import TestAPIViewSetMixin


class UtilsUtilitiesTestCase(TestAPIViewSetMixin, TestCase):

    def test_normalize_school_name(self):
        self.assertEqual(sources_utilities.normalize_school_name(''), 'Name unknown')
        self.assertEqual(sources_utilities.normalize_school_name('Test School Name'), 'Test School Name')
        self.assertEqual(sources_utilities.normalize_school_name('"Test School Name"'), 'Test School Name')

    def test_normalize_school_master_data_frame(self):
        df = pd.DataFrame.from_dict({'school_name': ['Test School'], 'school_id_govt': ['1234567']})
        self.assertEqual(len(sources_utilities.normalize_school_master_data_frame(df)), len(df))

        df = pd.DataFrame.from_dict({'school_name': ['Test School']})
        self.assertEqual(len(sources_utilities.normalize_school_master_data_frame(df)), len(df))

    def test_normalize_health_master_data_frame(self):
        df = pd.DataFrame.from_dict({'facility_name': ['Test Clinic'], 'health_id_govt': ['1234567']})
        self.assertEqual(len(sources_utilities.normalize_health_master_data_frame(df)), len(df))

        df = pd.DataFrame.from_dict({'facility_name': ['Test Clinic']})
        self.assertEqual(len(sources_utilities.normalize_health_master_data_frame(df)), len(df))

    def test_normalize_health_entity_master_data_frame_maps_cellular_coverage_type(self):
        df = pd.DataFrame.from_dict({
            'facility_name': ['Clinic A', 'Clinic B'],
            'cellular_coverage_type': ['4G', '5G'],
            'nearest_LTE_distance': [1.5, None],
            'nearest_UMTS_distance': [2.5, None],
            'nearest_GSM_distance': [3.5, None],
            'nearest_NR_distance': [6.5, None],
        })
        df = sources_utilities.normalize_health_entity_master_data_frame(df)
        self.assertEqual(df['coverage_type'].tolist(), ['4G', '5G'])
        self.assertEqual(df['nearest_lte_distance'].tolist()[0], 1.5)
        self.assertEqual(df['nearest_umts_distance'].tolist()[0], 2.5)
        self.assertEqual(df['nearest_gsm_distance'].tolist()[0], 3.5)
        self.assertEqual(df['nearest_nr_distance'].tolist()[0], 6.5)

    def test_normalize_health_entity_master_data_frame_keeps_coverage_type(self):
        df = pd.DataFrame.from_dict({
            'facility_name': ['Clinic A', 'Clinic B', 'Clinic C'],
            'coverage_type': ['3G', None, ' '],
            'cellular_coverage_type': ['4G', '5G', '2G'],
        })
        df = sources_utilities.normalize_health_entity_master_data_frame(df)
        self.assertEqual(df['coverage_type'].tolist(), ['3G', '5G', '2G'])

        df = pd.DataFrame.from_dict({'facility_name': ['Clinic A'], 'coverage_type': ['4G']})
        df = sources_utilities.normalize_health_entity_master_data_frame(df)
        self.assertEqual(df['coverage_type'].tolist(), ['4G'])

    def test_normalize_health_entity_master_data_frame_converts_numeric_string_distances(self):
        df = pd.DataFrame.from_dict({
            'facility_name': ['Clinic A', 'Clinic B'],
            'fiber_node_distance': ['123.4', '7'],
            'microwave_node_distance': ['0.5', 2],
        })
        df = sources_utilities.normalize_health_entity_master_data_frame(df)
        self.assertEqual(df['fiber_node_distance'].tolist(), [123.4, 7.0])
        self.assertEqual(df['microwave_node_distance'].tolist(), [0.5, 2.0])
        self.assertTrue(pd.api.types.is_numeric_dtype(df['fiber_node_distance']))

    def test_normalize_health_entity_master_data_frame_coerces_invalid_distances_to_nan(self):
        df = pd.DataFrame.from_dict({
            'facility_name': ['Clinic A', 'Clinic B', 'Clinic C', 'Clinic D'],
            'nearest_lte_distance': ['', 'NA', None, '1.5'],
        })
        df = sources_utilities.normalize_health_entity_master_data_frame(df)
        values = df['nearest_lte_distance'].tolist()
        self.assertTrue(all(pd.isna(value) for value in values[:3]))
        self.assertEqual(values[3], 1.5)

    def test_normalize_health_entity_master_data_frame_does_not_add_missing_distance_columns(self):
        df = pd.DataFrame.from_dict({'facility_name': ['Clinic A'], 'fiber_node_distance': ['1.5']})
        df = sources_utilities.normalize_health_entity_master_data_frame(df)
        self.assertEqual(df['fiber_node_distance'].tolist(), [1.5])
        for column in sources_utilities.HEALTH_ENTITY_MASTER_DISTANCE_COLUMNS:
            if column != 'fiber_node_distance':
                self.assertNotIn(column, df.columns)

    def test_normalize_health_entity_master_data_frame_converts_uppercase_nr_distance_string(self):
        df = pd.DataFrame.from_dict({
            'facility_name': ['Clinic A', 'Clinic B'],
            'nearest_NR_distance': ['6.5', ''],
        })
        df = sources_utilities.normalize_health_entity_master_data_frame(df)
        self.assertEqual(df['nearest_nr_distance'].tolist()[0], 6.5)
        self.assertTrue(pd.isna(df['nearest_nr_distance'].tolist()[1]))

    def test_sync_health_data_keeps_coverage_and_network_distances(self):
        from delta_sharing.reader import DeltaSharingReader
        from proco.locations.tests.factories import CountryFactory

        country = CountryFactory(iso3_format='GMB')
        health_master_fields = [
            f.name for f in sources_models.HealthEntityMasterIntermediateData._meta.get_fields()]
        df = pd.DataFrame.from_dict({
            'health_id_giga': ['hf-1'],
            'facility_name': ['Clinic A'],
            'facility_hours': ['24_7'],
            'cellular_coverage_type': ['4G'],
            'fiber_node_distance': [2.5],
            'microwave_node_distance': [3.5],
            'nearest_LTE_distance': [4.5],
            'nearest_UMTS_distance': [6.5],
            'nearest_GSM_distance': [7.5],
            'nearest_NR_distance': [5.5],
            'column_unknown_to_giga_maps': ['dropped'],
            DeltaSharingReader._change_type_col_name(): ['insert'],
            DeltaSharingReader._commit_version_col_name(): [1],
            DeltaSharingReader._commit_timestamp_col_name(): [pd.Timestamp('2026-10-01')],
        })

        df, cols_to_delete = sources_utilities.sort_and_modify_dataframe(
            df, health_master_fields, {}, 1, country, 'GMB', None)
        sources_utilities.sync_health_data(df, cols_to_delete, country, [])

        row = sources_models.HealthEntityMasterIntermediateData.objects.get(health_id_giga='hf-1')
        self.assertEqual(row.coverage_type, '4G')
        self.assertEqual(row.fiber_node_distance, 2.5)
        self.assertEqual(row.microwave_node_distance, 3.5)
        self.assertEqual(row.nearest_lte_distance, 4.5)
        self.assertEqual(row.nearest_umts_distance, 6.5)
        self.assertEqual(row.nearest_gsm_distance, 7.5)
        self.assertEqual(row.nearest_nr_distance, 5.5)

    def test_sync_health_data_stores_invalid_distances_as_none(self):
        from delta_sharing.reader import DeltaSharingReader
        from proco.locations.tests.factories import CountryFactory

        country = CountryFactory(iso3_format='GMB')
        health_master_fields = [
            f.name for f in sources_models.HealthEntityMasterIntermediateData._meta.get_fields()]
        df = pd.DataFrame.from_dict({
            'health_id_giga': ['hf-1', 'hf-2'],
            'facility_name': ['Clinic A', 'Clinic B'],
            'fiber_node_distance': ['2.5', 'NA'],
            'nearest_NR_distance': ['', '5.5'],
            DeltaSharingReader._change_type_col_name(): ['insert', 'insert'],
            DeltaSharingReader._commit_version_col_name(): [1, 1],
            DeltaSharingReader._commit_timestamp_col_name(): [pd.Timestamp('2026-10-01'), pd.Timestamp('2026-10-01')],
        })

        df, cols_to_delete = sources_utilities.sort_and_modify_dataframe(
            df, health_master_fields, {}, 1, country, 'GMB', None)
        sources_utilities.sync_health_data(df, cols_to_delete, country, [])

        first = sources_models.HealthEntityMasterIntermediateData.objects.get(health_id_giga='hf-1')
        second = sources_models.HealthEntityMasterIntermediateData.objects.get(health_id_giga='hf-2')
        self.assertEqual(first.fiber_node_distance, 2.5)
        self.assertIsNone(first.nearest_nr_distance)
        self.assertIsNone(second.fiber_node_distance)
        self.assertEqual(second.nearest_nr_distance, 5.5)

    def test_normalize_qos_data_frame(self):
        df = pd.DataFrame.from_dict({'school_name': ['Test School'], 'school_id_govt': ['1234567']})
        self.assertEqual(len(sources_utilities.normalize_qos_data_frame(df)), len(df))

        df = pd.DataFrame.from_dict({'school_name': ['Test School']})
        self.assertEqual(len(sources_utilities.normalize_qos_data_frame(df)), len(df))

    def test_has_changes_for_review(self):
        school = SchoolFactory()

        self.assertTrue(sources_utilities.has_changes_for_review({
            'school_name': 'School Name',
            'school_id_govt': 'School Id Govt',
            'admin1_id_giga': 'admin1_id_giga',
            'admin2_id_giga': 'admin2_id_giga',
            'latitude': 1234567,
            'longitude': 1234567,
            'education_level': 'Education Level',
            'connectivity_RT': None,
        }, school))

        self.assertTrue(sources_utilities.has_changes_for_review({
            'school_name': school.name,
            'school_id_govt': 'School Id Govt',
            'admin1_id_giga': 'admin1_id_giga',
            'admin2_id_giga': 'admin2_id_giga',
            'latitude': 1234567,
            'longitude': 1234567,
            'education_level': 'Education Level',
            'connectivity_RT': None,
        }, school))

        self.assertTrue(sources_utilities.has_changes_for_review({
            'school_name': school.name,
            'school_id_govt': school.external_id,
            'admin1_id_giga': 'admin1_id_giga',
            'admin2_id_giga': 'admin2_id_giga',
            'latitude': 1234567,
            'longitude': 1234567,
            'education_level': 'Education Level',
            'connectivity_RT': None,
        }, school))

        self.assertTrue(sources_utilities.has_changes_for_review({
            'school_name': school.name,
            'school_id_govt': school.external_id,
            'admin1_id_giga': None,
            'admin2_id_giga': None,
            'latitude': 1234567,
            'longitude': 1234567,
            'education_level': 'Education Level',
            'connectivity_RT': None,
        }, school))

        self.assertTrue(sources_utilities.has_changes_for_review({
            'school_name': school.name,
            'school_id_govt': school.external_id,
            'admin1_id_giga': None,
            'admin2_id_giga': None,
            'latitude': school.geopoint.y,
            'longitude': 1234567,
            'education_level': 'Education Level',
            'connectivity_RT': None,
        }, school))

        self.assertTrue(sources_utilities.has_changes_for_review({
            'school_name': school.name,
            'school_id_govt': school.external_id,
            'admin1_id_giga': None,
            'admin2_id_giga': None,
            'latitude': school.geopoint.y,
            'longitude': school.geopoint.x,
            'education_level': 'Education Level',
            'connectivity_RT': None,
        }, school))

        self.assertFalse(sources_utilities.has_changes_for_review({
            'school_name': school.name,
            'school_id_govt': school.external_id,
            'admin1_id_giga': school.admin1.giga_id_admin,
            'admin2_id_giga': None,
            'latitude': school.geopoint.y,
            'longitude': school.geopoint.x,
            'education_level': school.education_level,
            'connectivity_RT': None,
        }, school))

        self.assertTrue(sources_utilities.has_changes_for_review({
            'school_name': school.name,
            'school_id_govt': school.external_id,
            'admin1_id_giga': None,
            'admin2_id_giga': 'admin2_id_giga',
            'latitude': school.geopoint.y,
            'longitude': school.geopoint.x,
            'education_level': school.education_level,
            'connectivity_RT': None,
        }, school))

        self.assertTrue(sources_utilities.has_changes_for_review({
            'school_name': school.name,
            'school_id_govt': school.external_id,
            'admin1_id_giga': None,
            'admin2_id_giga': 'admin2_id_giga',
            'latitude': school.geopoint.y,
            'longitude': school.geopoint.x,
            'education_level': school.education_level,
            'connectivity_RT': None,
        }, None))

    def test_parse_row(self):
        df = pd.DataFrame.from_dict({'school_name': ['Test School'], 'timestamp': [pd.Timestamp(0)]})

        self.assertEqual(type(sources_utilities.parse_row(df.iloc[0])), dict)

    def test_parse_row_localizes_naive_timestamps_as_utc(self):
        naive = pd.Timestamp('2026-01-01 10:00:00')
        df = pd.DataFrame.from_dict({
            'school_id_giga': ['abc'],
            'timestamp': [naive],
            'school_location_ingestion_timestamp': [naive],
            'connectivity_RT_ingestion_timestamp': [naive],
            'connectivity_govt_ingestion_timestamp': [naive],
        })

        row = sources_utilities.parse_row(df.iloc[0])

        expected = pd.Timestamp('2026-01-01 10:00:00', tz='UTC')
        for col in [
            'timestamp',
            'school_location_ingestion_timestamp',
            'connectivity_RT_ingestion_timestamp',
            'connectivity_govt_ingestion_timestamp',
        ]:
            self.assertEqual(row[col], expected)
            self.assertEqual(str(row[col].tzinfo), 'UTC')

    def test_parse_row_keeps_aware_utc_timestamps(self):
        aware = pd.Timestamp('2026-01-01 10:00:00', tz='UTC')
        df = pd.DataFrame.from_dict({
            'school_id_giga': ['abc'],
            'timestamp': [aware],
            'school_location_ingestion_timestamp': [aware],
        })

        row = sources_utilities.parse_row(df.iloc[0])

        self.assertEqual(row['timestamp'], aware)
        self.assertEqual(str(row['timestamp'].tzinfo), 'UTC')
        self.assertEqual(row['school_location_ingestion_timestamp'], aware)

    def test_parse_row_converts_aware_non_utc_timestamps_to_utc(self):
        df = pd.DataFrame.from_dict({
            'school_id_giga': ['abc'],
            'timestamp': [pd.Timestamp('2026-01-01 22:30:00-03:00')],
        })

        row = sources_utilities.parse_row(df.iloc[0])

        self.assertEqual(row['timestamp'], pd.Timestamp('2026-01-02 01:30:00', tz='UTC'))
        self.assertEqual(str(row['timestamp'].tzinfo), 'UTC')
        self.assertEqual(row['timestamp'].date().isoformat(), '2026-01-02')

    def test_parse_row_leaves_missing_timestamps_as_none(self):
        df = pd.DataFrame.from_dict({
            'school_id_giga': ['abc', 'def', 'ghi'],
            'timestamp': [pd.Timestamp('2026-01-01 10:00:00'), pd.NaT, pd.NaT],
            'school_location_ingestion_timestamp': [None, None, None],
            'connectivity_RT_ingestion_timestamp': [
                pd.Timestamp('2026-01-01 10:00:00', tz='UTC'), pd.NaT, pd.NaT,
            ],
        })

        row = sources_utilities.parse_row(df.iloc[1])

        self.assertIsNone(row['timestamp'])
        self.assertIsNone(row['school_location_ingestion_timestamp'])
        self.assertIsNone(row['connectivity_RT_ingestion_timestamp'])
        self.assertNotIn('connectivity_govt_ingestion_timestamp', row)

    def test_parse_row_safe_converts_aware_non_utc_timestamps_to_utc(self):
        df = pd.DataFrame.from_dict({
            'school_id_giga': ['abc'],
            'timestamp': [pd.Timestamp('2026-01-01 10:00:00')],
            'school_location_ingestion_timestamp': [pd.Timestamp('2026-01-01 22:30:00-03:00')],
        })

        row = sources_utilities.parse_row_safe(df.iloc[0])

        self.assertEqual(row['timestamp'], pd.Timestamp('2026-01-01 10:00:00', tz='UTC'))
        self.assertEqual(row['school_location_ingestion_timestamp'], pd.Timestamp('2026-01-02 01:30:00', tz='UTC'))
        self.assertEqual(str(row['school_location_ingestion_timestamp'].tzinfo), 'UTC')

    def test_get_request_headers(self):
        request_configs = {
            'url': '/code/measurements/v2',
            'method': 'GET',
            'data_limit': 1000,
            'query_params': {
                'page': '{page_no}',
                'size': '{page_size}',
                'orderBy': 'created_at',
                'filterBy': 'created_at',
                'filterCondition': 'gt',
                'filterValue': 'last_measurement_date',
            },
            'auth_token_required': True,
            'headers': {
                'Content-Type': 'application/json'
            }
        }

        self.assertIn('Authorization', sources_utilities.get_request_headers(request_configs))
        self.assertEqual(sources_utilities.get_request_headers(request_configs)['Authorization'],
                         'Bearer dummy_value_to_raise_401_response_error_as_valid_key_not_available')

    # def test_load_qos_data_source_response_to_model(self):
    #     self.assertIsNone(sources_utilities.load_qos_data_source_response_to_model())
    #
    #     profile_file = os.path.join(
    #         settings.BASE_DIR,
    #         'qos_profile_{dt}.share'.format(
    #             dt=format_date(get_current_datetime_object())
    #         )
    #     )
    #
    #     self.assertFalse(os.path.isfile(profile_file))

    def test_sync_qos_realtime_data(self):
        self.assertIsNone(sources_utilities.sync_qos_realtime_data(123))

    def test_sync_dailycheckapp_realtime_data(self):
        self.assertIsNone(sources_utilities.sync_dailycheckapp_realtime_data())

    @patch('requests.get')
    def test_load_daily_check_app_data_source_response_to_model_with_unexpected_fields(self, mock_get):
        mock_response_1 = MagicMock()
        mock_response_1.status_code = 200
        mock_response_1.json.return_value = [
            {
                'timestamp': '2026-08-20T10:00:00Z',
                'created_at': '2026-08-20T10:00:00Z',
                'school_id': '12345',
                'giga_id_school': 'GIGA-12345',
                'download': 10.5,
                'upload': 5.2,
                'latency': 25,
                'country_code': 'BRA',
                'source': 'DailyCheckApp',
                'protocol': 'https',
                'extra_random_field': 'foobar',
            }
        ]
        mock_response_2 = MagicMock()
        mock_response_2.status_code = 200
        mock_response_2.json.return_value = []
        mock_get.side_effect = [mock_response_1, mock_response_2]

        request_configs = {
            'url': 'https://example.com/measurements',
            'method': 'GET',
            'data_limit': 1000,
            'auth_token_required': False,
            'headers': {'Content-Type': 'application/json'}
        }

        initial_count = sources_models.DailyCheckAppMeasurementData.objects.count()
        sources_utilities.load_daily_check_app_data_source_response_to_model(
            sources_models.DailyCheckAppMeasurementData,
            request_configs
        )
        self.assertEqual(sources_models.DailyCheckAppMeasurementData.objects.count(), initial_count + 1)
        record = sources_models.DailyCheckAppMeasurementData.objects.latest('created_at')
        self.assertEqual(record.school_id, '12345')
        self.assertEqual(record.download, 10.5)

    def test_sync_school_master_data_country_not_found(self):
        # Country does not exist in DB, should return None and not raise ValueError
        result = sources_utilities.sync_school_master_data(
            '/path/to/profile', 'share_name', 'schema_name', 'NONEXISTENT', {}, {}, {}
        )
        self.assertIsNone(result)

    @patch('delta_sharing.get_table_version')
    def test_sync_school_master_data_404_table_version(self, mock_get_table_version):
        from proco.locations.tests.factories import CountryFactory
        from requests.exceptions import HTTPError
        from requests.models import Response

        country = CountryFactory(iso3_format='TST')
        mock_response = Response()
        mock_response.status_code = 404
        mock_get_table_version.side_effect = HTTPError('404 Client Error: Not Found', response=mock_response)

        result = sources_utilities.sync_school_master_data(
            '/path/to/profile', 'share_name', 'schema_name', 'TST', {}, {}, {}
        )
        self.assertIsNone(result)

    @patch('delta_sharing.load_table_changes_as_pandas')
    @patch('delta_sharing.get_table_version')
    @patch('proco.data_sources.models.SchoolMasterData.get_last_version')
    def test_sync_school_master_data_version_reset(self, mock_get_last_version, mock_get_table_version, mock_load_changes):
        from proco.locations.tests.factories import CountryFactory

        country = CountryFactory(iso3_format='UKR')
        mock_get_last_version.return_value = 20
        mock_get_table_version.return_value = 3
        mock_load_changes.return_value = pd.DataFrame()

        sources_utilities.sync_school_master_data(
            '/path/to/profile', 'share_name', 'schema_name', 'UKR', {}, {}, {}
        )
        # Should have reset start version from 20 to 0 because 20 > 3
        mock_load_changes.assert_called_once()
        args, kwargs = mock_load_changes.call_args
        self.assertEqual(args[1], 0)
        self.assertEqual(args[2], 3)

    @patch('delta_sharing.load_table_changes_as_pandas')
    @patch('delta_sharing.get_table_version')
    def test_sync_school_master_data_400_load_changes(self, mock_get_table_version, mock_load_changes):
        from proco.locations.tests.factories import CountryFactory
        from requests.exceptions import HTTPError
        from requests.models import Response

        country = CountryFactory(iso3_format='ERR')
        mock_get_table_version.return_value = 5
        mock_response = Response()
        mock_response.status_code = 400
        mock_load_changes.side_effect = HTTPError('400 Client Error: Bad Request', response=mock_response)

        result = sources_utilities.sync_school_master_data(
            '/path/to/profile', 'share_name', 'schema_name', 'ERR', {}, {}, {}
        )
        self.assertIsNone(result)
