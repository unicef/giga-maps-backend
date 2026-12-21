from datetime import timedelta
from unittest import mock

from django.core.management import call_command
from django.test import SimpleTestCase, TestCase
from django.utils import timezone

from celery.exceptions import SoftTimeLimitExceeded
from isoweek import Week

from proco.accounts import models as accounts_models
from proco.connection_statistics import tasks as statistics_tasks
from proco.connection_statistics.management.commands import populate_school_live_weekly_metrics
from proco.connection_statistics.models import SchoolRealTimeWeeklyMetric
from proco.connection_statistics.tests.factories import SchoolDailyStatusFactory
from proco.locations.tests.factories import CountryFactory
from proco.schools.tests.factories import SchoolFactory


class WeeklyMetricTaskTimeLimitsTestCase(SimpleTestCase):
    """
    The worker default (celery.sh: soft 60 s, hard 300 s) is too short for these tasks, so each one
    sets its own limits, with time between the soft and the hard limit to stop cleanly.
    """

    def test_tasks_set_own_limits_above_worker_default(self):
        expected_limits = {
            statistics_tasks.populate_current_school_live_weekly_metrics: (10 * 60, 12 * 60),
            statistics_tasks.cleanup_old_school_live_weekly_metrics: (10 * 60, 12 * 60),
            statistics_tasks.populate_school_live_weekly_metrics: (30 * 60, 35 * 60),
            statistics_tasks.backfill_school_live_weekly_metrics_for_layer: (30 * 60, 35 * 60),
        }

        for task, (soft_limit, hard_limit) in expected_limits.items():
            with self.subTest(task=task.name):
                self.assertEqual(task.soft_time_limit, soft_limit)
                self.assertEqual(task.time_limit, hard_limit)
                self.assertLess(task.soft_time_limit, task.time_limit)


class PopulateCurrentWeeklyMetricsTaskTestCase(TestCase):
    """
    The beat task called directly (as the worker runs it, not through .delay()): it refreshes the
    previous and the current ISO week of every published live layer requirement.
    """

    @classmethod
    def setUpTestData(cls):
        call_command('load_system_data_layers', '--update_data_sources')
        app_source = accounts_models.DataSource.objects.filter(data_source_type='DAILY_CHECK_APP').first()
        speed_column = next(column for column in app_source.column_config if column['name'] == 'connectivity_speed')

        # only this layer is published and live, so the run has one known requirement
        accounts_models.DataLayer.objects.filter(type=accounts_models.DataLayer.LAYER_TYPE_LIVE).update(
            status=accounts_models.DataLayer.LAYER_STATUS_DRAFT)
        cls.country = CountryFactory()
        cls.school = SchoolFactory(country=cls.country, admin1=None)
        accounts_models.DataLayerDataSourceRelationship.objects.create(
            data_layer=accounts_models.DataLayer.objects.create(
                name='Weekly metric task test', type=accounts_models.DataLayer.LAYER_TYPE_LIVE,
                category=accounts_models.DataLayer.LAYER_CATEGORY_CONNECTIVITY,
                status=accounts_models.DataLayer.LAYER_STATUS_PUBLISHED, applicable_countries=[cls.country.id],
            ),
            data_source=app_source, data_source_column=speed_column,
            data_source_column_function={'name': 'avg', 'sql': 'AVG({col_name})'},
        )

        today = timezone.localdate()
        previous_year, previous_week, _ = (today - timedelta(days=7)).isocalendar()
        current_year, current_week, _ = today.isocalendar()
        cls.previous_week = (previous_year, previous_week)
        cls.current_week = (current_year, current_week)

        # Monday and Sunday of the previous week (both in the past) and today
        previous_monday = Week(previous_year, previous_week).monday()
        cls.previous_week_rows = [
            SchoolDailyStatusFactory(school=cls.school, date=previous_monday, live_data_source='DAILY_CHECK_APP_MLAB',
                                     connectivity_speed=10000000),
            SchoolDailyStatusFactory(school=cls.school, date=previous_monday + timedelta(days=6),
                                     live_data_source='DAILY_CHECK_APP_MLAB', connectivity_speed=30000000),
        ]
        SchoolDailyStatusFactory(school=cls.school, date=today, live_data_source='DAILY_CHECK_APP_MLAB',
                                 connectivity_speed=5000000)

    def get_metric(self, year_week):
        return SchoolRealTimeWeeklyMetric.objects.get(
            school=self.school, country=self.country, year=year_week[0], week=year_week[1])

    def test_direct_call_populates_previous_and_current_week(self):
        statistics_tasks.populate_current_school_live_weekly_metrics()

        previous = self.get_metric(self.previous_week)
        self.assertEqual(previous.metric_name, 'connectivity_speed')
        self.assertEqual(previous.agg_function, 'avg')
        self.assertEqual(previous.agg_value, 20000000)
        self.assertEqual(previous.sample_count, 2)
        self.assertEqual(previous.date, Week(*self.previous_week).monday())

        current = self.get_metric(self.current_week)
        self.assertEqual(current.agg_value, 5000000)
        self.assertEqual(current.sample_count, 1)

    def test_second_call_replaces_rows_without_duplicates(self):
        statistics_tasks.populate_current_school_live_weekly_metrics()
        first_ids = set(SchoolRealTimeWeeklyMetric.objects.values_list('id', flat=True))

        daily_row = self.previous_week_rows[0]
        daily_row.connectivity_speed = 50000000
        daily_row.save()
        statistics_tasks.populate_current_school_live_weekly_metrics()

        self.assertEqual(SchoolRealTimeWeeklyMetric.objects.count(), 2)
        self.assertTrue(first_ids.isdisjoint(SchoolRealTimeWeeklyMetric.objects.values_list('id', flat=True)))
        self.assertEqual(self.get_metric(self.previous_week).agg_value, 40000000)

    def test_cut_batch_keeps_the_previous_rows(self):
        """
        A soft limit that lands between the DELETE and the INSERT of one batch rolls the batch back:
        the week keeps the rows of the last complete run instead of losing them.
        """
        statistics_tasks.populate_current_school_live_weekly_metrics()
        previous_values = dict(SchoolRealTimeWeeklyMetric.objects.values_list('week', 'agg_value'))

        with mock.patch.object(
            populate_school_live_weekly_metrics.Command, 'insert_aggregate_rows',
            side_effect=SoftTimeLimitExceeded(),
        ):
            with self.assertRaises(SoftTimeLimitExceeded):
                statistics_tasks.populate_current_school_live_weekly_metrics()

        self.assertEqual(dict(SchoolRealTimeWeeklyMetric.objects.values_list('week', 'agg_value')), previous_values)
