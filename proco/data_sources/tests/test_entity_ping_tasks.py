from datetime import date
from unittest import mock

from django.test import TestCase, override_settings

from requests.exceptions import HTTPError

from proco.background.models import BackgroundTask
from proco.connection_statistics.config import app_config as statistics_configs
from proco.connection_statistics.models import EntityDailyStatus
from proco.data_sources import tasks as sources_tasks
from proco.entities.factories import EntityFactory
from proco.entities.models import EntityType
from proco.locations.tests.factories import CountryFactory
from proco.taskapp import app as celery_app
from proco.taskapp import finalize_setup

DATA_SOURCE_CONFIG = {
    'DAILY_CHECK_APP': {
        'BASE_URL': 'https://meter.test/api/v1',
        'API_CODE': 'DAILY_CHECK_APP',
    },
}
DAY = date(2026, 12, 7)


class FakeResponse(object):
    """
    FakeResponse
        Minimal stand-in for requests.Response
    """

    def __init__(self, status_code=200, payload=None, text=''):
        self.status_code = status_code
        self._payload = payload
        self.text = text

    def json(self):
        return self._payload


def ping_record(giga_id, uptime, latency, connected_true, connected_all, day='2026-12-07T00:00:00.000Z'):
    return {
        'timestamp_date': day,
        'entity_type': 'health',
        'giga_id': giga_id,
        'is_connected_true': connected_true,
        'is_connected_all': connected_all,
        'uptime': uptime,
        'unloaded_latency_avg': latency,
    }


def page(records, total=None, scheduler_status='completed'):
    return FakeResponse(payload={
        'meta': {'total': len(records) if total is None else total, 'aggregationSchedulerStatus': scheduler_status},
        'data': records,
    })


@override_settings(DATA_SOURCE_CONFIG=DATA_SOURCE_CONFIG, HEALTH_GIGA_METER_PING_ENABLE_AUTO_SYNC=True)
@mock.patch('proco.data_sources.tasks.source_utilities.get_request_headers', return_value={})
class EntityPingTasksTestCase(TestCase):
    databases = ['default']

    @classmethod
    def setUpTestData(cls):
        EntityType.objects.get_or_create(
            code='health',
            name='Health Facility',
            master_data_model='data_sources.HealthEntityMasterIntermediateData',
            detail_model='entities.HealthEntity',
            detail_related_name='health_entity',
        )
        cls.country = CountryFactory(iso3_format='ESP')
        cls.other_country = CountryFactory(iso3_format='KEN')
        cls.entity, _ = EntityFactory.create_entity(
            'health', country=cls.country, giga_id='facility-1', detail_kwargs={'facility_id_govt': 'govt-1'})
        # Same giga_id in another country: giga_id is only unique per entity type and country
        cls.other_entity, _ = EntityFactory.create_entity(
            'health', country=cls.other_country, giga_id='facility-1', detail_kwargs={'facility_id_govt': 'govt-2'})

    def setUp(self):
        BackgroundTask.objects.all().delete()

    def responses_by_country(self, responses):
        """Route requests.get by the country_iso3_code param to a list of responses."""
        queues = {iso3: list(items) for iso3, items in responses.items()}

        def fake_get(url, params=None, headers=None, timeout=None):
            return queues[params['country_iso3_code']].pop(0)

        return fake_get

    def ongoing_responses(self):
        return {iso3: [page([], scheduler_status='on_going')] for iso3 in ('ESP', 'KEN')}

    def run_task(self, responses, **kwargs):
        with mock.patch('proco.data_sources.tasks.requests.get',
                        side_effect=self.responses_by_country(responses)) as get_mock:
            sources_tasks.update_entity_ping_data_from_giga_meter(date_str='2026-12-08', **kwargs)
        return get_mock

    def test_devices_are_averaged_per_entity_and_day(self, _):
        get_mock = self.run_task({
            'ESP': [page([
                ping_record('facility-1', 100.0, 20.0, 48, 48),
                ping_record('facility-1', 50.0, 40.0, 24, 48),
            ])],
            'KEN': [page([])],
        })

        row = EntityDailyStatus.objects.get(entity=self.entity, date=DAY)
        self.assertEqual(row.live_data_source, statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE)
        self.assertEqual(row.uptime, 75.0)
        self.assertEqual(row.connectivity_latency, 30.0)
        self.assertEqual(row.is_connected_true, 36.0)
        self.assertEqual(row.is_connected_all, 48.0)
        self.assertIsNone(row.connectivity_speed)
        # The row of the same giga_id in the other country is untouched
        self.assertFalse(EntityDailyStatus.objects.filter(entity=self.other_entity).exists())

        params = get_mock.call_args_list[0][1]['params']
        self.assertEqual(get_mock.call_args_list[0][0][0], 'https://meter.test/api/v1/ping-aggregation/entity-records')
        self.assertEqual(params['entity_type'], 'health')
        self.assertEqual(params['from'], '2026-12-07')
        self.assertEqual(params['to'], '2026-12-08')
        self.assertEqual(params['pageSize'], sources_tasks.ENTITY_PING_RECORDS_PAGE_SIZE)
        self.assertEqual(get_mock.call_args_list[0][1]['timeout'], sources_tasks.ENTITY_PING_RECORDS_TIMEOUT_SECONDS)

    def test_ping_upsert_keeps_speeds_from_measurements(self, _):
        EntityDailyStatus.objects.create(
            entity=self.entity, date=DAY, live_data_source=statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE,
            connectivity_speed=5000000, connectivity_upload_speed=1000000, connectivity_latency=99.0,
        )

        self.run_task({'ESP': [page([ping_record('facility-1', 90.0, 15.0, 40, 48)])], 'KEN': [page([])]})

        row = EntityDailyStatus.objects.get(entity=self.entity, date=DAY)
        self.assertEqual(row.connectivity_speed, 5000000)
        self.assertEqual(row.connectivity_upload_speed, 1000000)
        self.assertEqual(row.uptime, 90.0)
        self.assertEqual(row.connectivity_latency, 15.0)
        self.assertEqual(row.is_connected_true, 40.0)
        self.assertEqual(EntityDailyStatus.objects.filter(entity=self.entity).count(), 1)

    def test_measurement_upsert_keeps_ping_connectivity(self, _):
        EntityDailyStatus.objects.create(
            entity=self.entity, date=DAY, live_data_source=statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE,
            uptime=90.0, is_connected_true=40.0, is_connected_all=48.0,
        )

        sources_tasks.bulk_upsert_entity_daily_status([EntityDailyStatus(
            entity=self.entity, date=DAY, live_data_source=statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE,
            connectivity_speed=5000000, connectivity_upload_speed=1000000, connectivity_latency=20.0,
        )])

        row = EntityDailyStatus.objects.get(entity=self.entity, date=DAY)
        self.assertEqual(row.connectivity_speed, 5000000)
        self.assertEqual(row.uptime, 90.0)
        self.assertEqual(row.is_connected_true, 40.0)
        self.assertEqual(row.is_connected_all, 48.0)

    def test_ping_rows_do_not_move_the_measurement_watermark(self, _):
        measured_day = date(2026, 12, 4)
        EntityDailyStatus.objects.create(
            entity=self.entity, date=measured_day, live_data_source=statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE,
            connectivity_speed=5000000,
        )
        # Ping-only row of a later day, as written by update_entity_ping_data_from_giga_meter
        EntityDailyStatus.objects.create(
            entity=self.entity, date=DAY, live_data_source=statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE,
            uptime=90.0, is_connected_true=40.0, is_connected_all=48.0,
        )

        with mock.patch('proco.data_sources.tasks.cache.get', return_value=None):
            with mock.patch('proco.data_sources.tasks.fetch_entity_giga_meter_ping_data', return_value=[]) as fetch:
                with mock.patch('proco.utils.tasks.update_entity_records'):
                    sources_tasks.run_entity_ping_aggregation('health', mock.Mock(), sources_tasks.logger)

        watermarks = {c[0][1]: c[1]['last_measurement_date'] for c in fetch.call_args_list}
        self.assertEqual(watermarks['ESP'], '2026-12-04T00:00:00Z')

    def test_measurement_rows_no_longer_set_connectivity(self, _):
        results = sources_tasks.aggregate_entity_ping_rows(
            [{'giga_id': 'facility-1', 'timestamp_date__date': DAY, 'download_speed': 10, 'upload_speed': 5,
              'avg_latency': 30}],
            {'facility-1': self.entity},
        )
        self.assertNotIn('is_connected', results[0])

    def test_pages_until_total(self, _):
        size = sources_tasks.ENTITY_PING_RECORDS_PAGE_SIZE
        first = [ping_record('facility-1', 100.0, 10.0, 48, 48) for _ in range(size)]
        get_mock = self.run_task({
            'ESP': [page(first, total=size + 1), page([ping_record('facility-1', 0.0, None, 0, 48)], total=size + 1)],
            'KEN': [page([])],
        })

        esp_pages = [c[1]['params']['page'] for c in get_mock.call_args_list
                     if c[1]['params']['country_iso3_code'] == 'ESP']
        self.assertEqual(esp_pages, [1, 2])
        row = EntityDailyStatus.objects.get(entity=self.entity, date=DAY)
        self.assertAlmostEqual(row.uptime, 100.0 * size / (size + 1))

    def test_unknown_country_is_skipped(self, _):
        unknown = FakeResponse(status_code=400, text='{"message":"Unknown country_iso3_code \\"KEN\\""}')
        self.run_task({'KEN': [unknown], 'ESP': [page([ping_record('facility-1', 80.0, 10.0, 30, 48)])]})

        self.assertEqual(EntityDailyStatus.objects.get(entity=self.entity, date=DAY).uptime, 80.0)

    def test_other_errors_raise_and_country_is_reported(self, _):
        with self.assertLogs('gigamaps.proco.data_sources.tasks', level='ERROR') as logs:
            self.run_task({'KEN': [FakeResponse(status_code=401, text='Invalid bearer token')],
                           'ESP': [page([ping_record('facility-1', 80.0, 10.0, 30, 48)])]})

        self.assertTrue(any('Error processing country KEN' in line for line in logs.output))
        self.assertEqual(EntityDailyStatus.objects.get(entity=self.entity, date=DAY).uptime, 80.0)
        with mock.patch('proco.data_sources.tasks.requests.get', return_value=FakeResponse(status_code=500)):
            with self.assertRaises(HTTPError):
                list(sources_tasks.fetch_entity_ping_records('health', 'ESP', DAY, DAY, sources_tasks.logger))

    def test_task_fails_when_every_country_fails(self, _):
        unauthorized = FakeResponse(status_code=401, text='Invalid bearer token')
        with self.assertRaises(HTTPError):
            self.run_task({'ESP': [unauthorized], 'KEN': [unauthorized]})

        self.assertFalse(EntityDailyStatus.objects.exists())
        background_task = BackgroundTask.objects.get()
        self.assertIn('Error: API returned 401', background_task.log)
        self.assertNotIn('completed successfully', background_task.log)

    def test_task_does_not_fail_when_every_country_is_unknown(self, _):
        unknown = FakeResponse(status_code=400, text='{"message":"Unknown country_iso3_code"}')
        self.run_task({'ESP': [unknown], 'KEN': [unknown]})

        self.assertIn('completed successfully', BackgroundTask.objects.get().log)

    def test_ongoing_aggregation_schedules_retry(self, _):
        with mock.patch.object(sources_tasks.update_entity_ping_data_from_giga_meter, 'apply_async') as retry:
            self.run_task(self.ongoing_responses())

        retry.assert_called_once()
        self.assertEqual(retry.call_args[1]['kwargs'], {
            'entity_type_code': 'health', 'date_str': '2026-12-08', 'force_tasks': False, 'retry_attempt': 1,
        })
        self.assertEqual(retry.call_args[1]['countdown'], 15 * 60)

    def test_ongoing_aggregation_stops_after_max_retries(self, _):
        with mock.patch.object(sources_tasks.update_entity_ping_data_from_giga_meter, 'apply_async') as retry:
            self.run_task(self.ongoing_responses(), retry_attempt=sources_tasks.ENTITY_GIGA_METER_MAX_RETRIES)

        retry.assert_not_called()

    @override_settings(HEALTH_GIGA_METER_PING_ENABLE_AUTO_SYNC=False)
    def test_disabled_flag_does_nothing(self, _):
        with mock.patch('proco.data_sources.tasks.requests.get') as get_mock:
            sources_tasks.update_entity_ping_data_from_giga_meter()

        get_mock.assert_not_called()
        self.assertFalse(BackgroundTask.objects.exists())

    def test_running_task_is_not_started_twice(self, _):
        with mock.patch('proco.data_sources.tasks.background_task_utilities.task_on_start', return_value=None):
            with mock.patch('proco.data_sources.tasks.requests.get') as get_mock:
                sources_tasks.update_entity_ping_data_from_giga_meter()

        get_mock.assert_not_called()

    def test_scheduled_after_each_giga_meter_aggregation_run(self, _):
        finalize_setup(sender=celery_app)

        entry = celery_app.conf.beat_schedule['proco.data_sources.tasks.update_entity_ping_data_from_giga_meter']
        self.assertEqual(entry['task'], 'proco.data_sources.tasks.update_entity_ping_data_from_giga_meter')
        self.assertEqual(entry['schedule'].hour, {9, 15, 21, 23})
        self.assertEqual(entry['schedule'].minute, {20})
