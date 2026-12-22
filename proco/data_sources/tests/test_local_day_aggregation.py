from datetime import date, datetime, timedelta
from datetime import timezone as dt_timezone
from unittest.mock import MagicMock, patch

from django.core.exceptions import ValidationError
from django.core.management import call_command
from django.test import SimpleTestCase, TestCase

import pytz

from proco.background.models import BackgroundTask
from proco.connection_statistics.config import app_config as statistics_configs
from proco.connection_statistics.models import CountryWeeklyStatus, SchoolDailyStatus, SchoolWeeklyStatus
from proco.connection_statistics.tests.factories import RealTimeConnectivityFactory
from proco.connection_statistics.utils import aggregate_real_time_data_to_school_daily_status
from proco.data_sources import api as sources_api
from proco.data_sources import models as sources_models
from proco.data_sources import tasks as sources_tasks
from proco.data_sources import utils as source_utilities
from proco.data_sources.management.commands import data_loss_recovery_for_pcdc_weekly as pcdc_weekly_command
from proco.data_sources.management.commands import data_loss_recovery_for_qos_dates as qos_dates_command
from proco.locations.models import Country, validate_timezone_name
from proco.locations.serializers import CountryUpdateRetrieveSerializer
from proco.locations.tests.factories import CountryFactory
from proco.schools.tests.factories import SchoolFactory
from proco.utils import dates as date_utilities

QOS = statistics_configs.QOS_SOURCE
METER = statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE

FIJI = 'Pacific/Fiji'  # UTC+12, no daylight saving since 2022
HONDURAS = 'America/Tegucigalpa'  # UTC-6
SRI_LANKA = 'Asia/Colombo'  # UTC+5:30
ALBANIA = 'Europe/Tirane'  # UTC+1, UTC+2 in summer


def utc(year, month, day, hour=0, minute=0):
    return datetime(year, month, day, hour, minute, tzinfo=dt_timezone.utc)


def local(tz_name, year, month, day, hour=0, minute=0):
    return pytz.timezone(tz_name).localize(datetime(year, month, day, hour, minute)).astimezone(pytz.utc)


class LocalDayHelpersTestCase(SimpleTestCase):

    def test_utc_range_of_utc_day_is_the_utc_day(self):
        self.assertEqual(
            date_utilities.get_utc_range_for_local_date(date(2026, 6, 10), 'UTC'),
            (utc(2026, 6, 10), utc(2026, 6, 11)),
        )
        self.assertEqual(
            date_utilities.get_utc_range_for_local_date(date(2026, 6, 10), ''),
            (utc(2026, 6, 10), utc(2026, 6, 11)),
        )

    def test_utc_range_east_and_west_of_utc(self):
        self.assertEqual(
            date_utilities.get_utc_range_for_local_date(date(2026, 6, 10), FIJI),
            (utc(2026, 6, 9, 12), utc(2026, 6, 10, 12)),
        )
        self.assertEqual(
            date_utilities.get_utc_range_for_local_date(date(2026, 6, 10), HONDURAS),
            (utc(2026, 6, 10, 6), utc(2026, 6, 11, 6)),
        )
        self.assertEqual(
            date_utilities.get_utc_range_for_local_date(date(2026, 6, 10), SRI_LANKA),
            (utc(2026, 6, 9, 18, 30), utc(2026, 6, 10, 18, 30)),
        )

    def test_utc_range_of_daylight_saving_days(self):
        start, end = date_utilities.get_utc_range_for_local_date(date(2026, 3, 29), ALBANIA)
        self.assertEqual((start, end), (utc(2026, 3, 28, 23), utc(2026, 3, 29, 22)))
        self.assertEqual(end - start, timedelta(hours=23))

        start, end = date_utilities.get_utc_range_for_local_date(date(2026, 10, 25), ALBANIA)
        self.assertEqual((start, end), (utc(2026, 10, 24, 22), utc(2026, 10, 25, 23)))
        self.assertEqual(end - start, timedelta(hours=25))

    def test_local_date_and_today(self):
        self.assertEqual(date_utilities.get_local_date(utc(2026, 6, 10, 13), FIJI), date(2026, 6, 11))
        self.assertEqual(date_utilities.get_local_date(utc(2026, 6, 10, 5), HONDURAS), date(2026, 6, 9))
        self.assertEqual(date_utilities.get_local_date(datetime(2026, 6, 10, 5), HONDURAS), date(2026, 6, 9))
        self.assertEqual(date_utilities.get_local_today('UTC', now=utc(2026, 6, 10, 23, 59)), date(2026, 6, 10))
        self.assertEqual(date_utilities.get_local_today(FIJI, now=utc(2026, 6, 10, 12)), date(2026, 6, 11))

    def test_local_dates_overlapping_utc_dates(self):
        days = [date(2026, 6, 10), date(2026, 6, 11)]
        self.assertEqual(date_utilities.get_local_dates_for_utc_dates(days, 'UTC'), days)
        self.assertEqual(
            date_utilities.get_local_dates_for_utc_dates(days, FIJI),
            [date(2026, 6, 10), date(2026, 6, 11), date(2026, 6, 12)],
        )
        self.assertEqual(
            date_utilities.get_local_dates_for_utc_dates([datetime(2026, 6, 10, 0, 0)], HONDURAS),
            [date(2026, 6, 9), date(2026, 6, 10)],
        )

    def test_timezone_validator(self):
        validate_timezone_name('UTC')
        validate_timezone_name(FIJI)
        with self.assertRaises(ValidationError):
            validate_timezone_name('Mars/Olympus_Mons')

    def test_timezone_is_read_only_in_the_country_api(self):
        self.assertTrue(CountryUpdateRetrieveSerializer().fields['timezone'].read_only)


class LocalDayDailyAggregationTestCase(TestCase):
    databases = ['default']

    @classmethod
    def setUpTestData(cls):
        cls.fiji = CountryFactory(code='FJ', iso3_format='FJI', timezone=FIJI)
        cls.honduras = CountryFactory(code='HN', iso3_format='HND', timezone=HONDURAS)
        cls.utc_country = CountryFactory(code='UZ', iso3_format='UZB')
        cls.albania = CountryFactory(code='AL', iso3_format='ALB', timezone=ALBANIA)

    def add_measurement(self, school, created, speed, source=QOS):
        RealTimeConnectivityFactory(school=school, created=created, live_data_source=source, connectivity_speed=speed)

    def daily_speeds(self, school):
        return dict(SchoolDailyStatus.objects.filter(school=school).values_list('date', 'connectivity_speed'))

    def test_default_timezone_is_utc(self):
        self.assertEqual(self.utc_country.timezone, 'UTC')

    def test_measurements_fall_in_the_local_day_east_and_west(self):
        for country in (self.fiji, self.honduras):
            school = SchoolFactory(country=country)
            self.add_measurement(school, local(country.timezone, 2026, 6, 10, 23, 59), 1000)
            self.add_measurement(school, local(country.timezone, 2026, 6, 11, 0, 1), 3000)

            for day in (date(2026, 6, 10), date(2026, 6, 11)):
                aggregate_real_time_data_to_school_daily_status(country, day)

            self.assertEqual(self.daily_speeds(school), {date(2026, 6, 10): 1000, date(2026, 6, 11): 3000})

    def test_utc_country_keeps_the_utc_day(self):
        school = SchoolFactory(country=self.utc_country)
        self.add_measurement(school, utc(2026, 6, 10, 0, 0), 1000)
        self.add_measurement(school, utc(2026, 6, 10, 23, 59), 3000)
        self.add_measurement(school, utc(2026, 6, 11, 0, 0), 9000)

        aggregate_real_time_data_to_school_daily_status(self.utc_country, date(2026, 6, 10))

        self.assertEqual(self.daily_speeds(school), {date(2026, 6, 10): 2000})

    def test_daylight_saving_days(self):
        school = SchoolFactory(country=self.albania)
        # 23 h day: 02:00-03:00 local does not exist on 2026-03-29
        self.add_measurement(school, utc(2026, 3, 28, 23, 30), 1000)  # 00:30 local
        self.add_measurement(school, utc(2026, 3, 29, 21, 30), 3000)  # 23:30 local (UTC+2)
        self.add_measurement(school, utc(2026, 3, 29, 22, 30), 9000)  # 00:30 local on the 30th
        # 25 h day: 02:00-03:00 local happens twice on 2026-10-25
        self.add_measurement(school, utc(2026, 10, 24, 22, 30), 2000)  # 00:30 local (UTC+2)
        self.add_measurement(school, utc(2026, 10, 25, 22, 30), 4000)  # 23:30 local (UTC+1)

        for day in (date(2026, 3, 29), date(2026, 10, 25)):
            aggregate_real_time_data_to_school_daily_status(self.albania, day)

        self.assertEqual(self.daily_speeds(school), {date(2026, 3, 29): 2000, date(2026, 10, 25): 3000})

    def test_sunday_night_west_of_utc_belongs_to_the_previous_iso_week(self):
        school = SchoolFactory(country=self.honduras)
        sunday = date(2026, 6, 14)
        self.add_measurement(school, local(HONDURAS, 2026, 6, 14, 23, 30), 5000)  # Monday 05:30 UTC

        sources_tasks.finalize_previous_day_data(None, self.honduras.id, sunday)

        self.assertEqual(self.daily_speeds(school), {sunday: 5000})
        weekly = SchoolWeeklyStatus.objects.get(school=school)
        self.assertEqual((weekly.year, weekly.week), (2026, 24))
        self.assertTrue(CountryWeeklyStatus.objects.filter(country=self.honduras, year=2026, week=24).exists())

    def test_monday_morning_east_of_utc_belongs_to_the_new_iso_week_across_years(self):
        school = SchoolFactory(country=self.fiji)
        monday = date(2027, 1, 4)  # ISO 2027-W01. Its UTC range starts on Sunday 2027-01-03 in 2026-W53
        self.add_measurement(school, local(FIJI, 2027, 1, 4, 0, 30), 5000)

        sources_tasks.finalize_previous_day_data(None, self.fiji.id, monday)

        weekly = SchoolWeeklyStatus.objects.get(school=school)
        self.assertEqual((weekly.year, weekly.week), (2027, 1))

    def test_final_run_includes_measurements_of_the_last_local_hour(self):
        school = SchoolFactory(country=self.honduras)
        day = date(2026, 6, 10)
        self.add_measurement(school, local(HONDURAS, 2026, 6, 10, 12), 1000)

        # Provisional: the intraday run of 2026-06-11 02:10 UTC aggregates 2026-06-10 in Honduras (20:10 local)
        intraday_day = source_utilities.get_live_data_finalize_date(HONDURAS, True, utc(2026, 6, 11, 2, 10))
        self.assertEqual(intraday_day, day)
        sources_tasks.finalize_previous_day_data(None, self.honduras.id, intraday_day)
        self.assertEqual(self.daily_speeds(school), {day: 1000})

        # 23:30 local measurement, pulled on the next morning
        self.add_measurement(school, local(HONDURAS, 2026, 6, 10, 23, 30), 3000)

        final_day = source_utilities.get_live_data_finalize_date(HONDURAS, False, utc(2026, 6, 12, 0, 30))
        self.assertEqual(final_day, day)
        sources_tasks.finalize_previous_day_data(None, self.honduras.id, final_day)
        self.assertEqual(self.daily_speeds(school), {day: 2000})

        # A second final run changes nothing
        rows = list(SchoolDailyStatus.objects.filter(school=school).values_list('id', 'connectivity_speed'))
        sources_tasks.finalize_previous_day_data(None, self.honduras.id, final_day)
        self.assertEqual(
            list(SchoolDailyStatus.objects.filter(school=school).values_list('id', 'connectivity_speed')), rows)

    def test_country_save_in_weekly_status_keeps_a_timezone_set_meanwhile(self):
        school = SchoolFactory(country=self.utc_country)
        self.add_measurement(school, utc(2026, 6, 10, 12), 1000)
        # With an older last weekly row, the new week row makes the set_date_of_join signal save the country too
        CountryWeeklyStatus.objects.filter(country=self.utc_country).update(date=date(2000, 1, 3), year=2000, week=1)
        country = type(self.utc_country).objects.get(id=self.utc_country.id)
        # Timezone changed while the finalize task holds an old copy of the country
        type(self.utc_country).objects.filter(id=country.id).update(timezone=FIJI)

        aggregate_real_time_data_to_school_daily_status(country, date(2026, 6, 10))
        sources_tasks.aggregate_school_daily_status_to_school_weekly_status(country, date(2026, 6, 10))
        sources_tasks.update_country_weekly_status(country, date(2026, 6, 10))

        country.refresh_from_db()
        self.assertEqual(country.timezone, FIJI)
        self.assertIsNotNone(country.last_weekly_status_id)

    def test_new_week_row_signal_keeps_a_timezone_set_meanwhile(self):
        CountryWeeklyStatus.objects.filter(country=self.utc_country).update(date=date(2000, 1, 3), year=2000, week=1)
        country = type(self.utc_country).objects.get(id=self.utc_country.id)
        type(self.utc_country).objects.filter(id=country.id).update(timezone=FIJI)

        # Same call as update_country_weekly_status with the country loaded at the start of the finalize task
        new_week = CountryWeeklyStatus.objects.create(country=country, year=2026, week=24)

        country.refresh_from_db()
        self.assertEqual(country.timezone, FIJI)
        self.assertEqual(country.last_weekly_status_id, new_week.id)


class LocalDayLiveDataRunsTestCase(TestCase):
    databases = ['default']

    @classmethod
    def setUpTestData(cls):
        cls.fiji = CountryFactory(code='FJ', iso3_format='FJI', timezone=FIJI)
        cls.honduras = CountryFactory(code='HN', iso3_format='HND', timezone=HONDURAS)
        cls.utc_country = CountryFactory(code='UZ', iso3_format='UZB')

    def setUp(self):
        BackgroundTask.objects.all().delete()
        super().setUp()

    def run_task(self, task, now, **kwargs):
        """Runs the task with a frozen clock and returns {country_id: [dates]} of the finalize signatures."""
        captured = []

        def capture_group(tasks):
            captured.extend(tasks)
            return MagicMock()

        with patch('proco.core.utils.get_current_datetime_object', return_value=now), \
                patch.object(sources_tasks, 'chain') as chain_mock, \
                patch.object(sources_tasks, 'chord'), \
                patch.object(sources_tasks, 'group', side_effect=capture_group):
            task(**kwargs)

        self.assertTrue(chain_mock.return_value.delay.called)
        dates = {}
        for signature in captured:
            country_id, day = signature.args
            dates.setdefault(country_id, []).append(day)
        return dates

    def add_final_run_record(self, run_datetime):
        BackgroundTask.objects.create(
            task_id=str(run_datetime),
            name='update_live_data_status_{0}_False'.format(run_datetime.strftime('%d%m%Y_%H')),
            created_at=run_datetime,
        )

    def expected(self, fiji, honduras, utc_country):
        return {self.fiji.id: fiji, self.honduras.id: honduras, self.utc_country.id: utc_country}

    def country_dates(self, dates):
        return {key: value for key, value in dates.items() if key in (self.fiji.id, self.honduras.id,
                                                                      self.utc_country.id)}

    def test_intraday_runs_aggregate_the_local_today(self):
        for hour, minute, fiji, honduras, utc_today in (
            (2, 10, date(2026, 6, 10), date(2026, 6, 9), date(2026, 6, 10)),
            (8, 10, date(2026, 6, 10), date(2026, 6, 10), date(2026, 6, 10)),
            (14, 10, date(2026, 6, 11), date(2026, 6, 10), date(2026, 6, 10)),
            (20, 10, date(2026, 6, 11), date(2026, 6, 10), date(2026, 6, 10)),
        ):
            BackgroundTask.objects.all().delete()
            dates = self.run_task(sources_tasks.update_live_data, utc(2026, 6, 10, hour, minute), today=True)
            self.assertEqual(self.country_dates(dates), self.expected([fiji], [honduras], [utc_today]), hour)

    def test_final_run_closes_today_minus_two_with_timezone_and_yesterday_in_utc(self):
        now = utc(2026, 6, 12, 0, 30)
        self.add_final_run_record(utc(2026, 6, 11, 0, 30))

        dates = self.run_task(sources_tasks.update_live_data, now, today=False)

        self.assertEqual(
            self.country_dates(dates), self.expected([date(2026, 6, 10)], [date(2026, 6, 10)], [date(2026, 6, 11)]))

    def test_final_run_also_closes_the_day_of_a_missed_final_run(self):
        now = utc(2026, 6, 12, 0, 30)

        with self.assertLogs('gigamaps.proco.data_sources.tasks', level='WARNING'):
            dates = self.run_task(sources_tasks.update_live_data, now, today=False)

        self.assertEqual(self.country_dates(dates), self.expected(
            [date(2026, 6, 10), date(2026, 6, 9)],
            [date(2026, 6, 10), date(2026, 6, 9)],
            [date(2026, 6, 11)],
        ))

    def test_a_late_final_run_yesterday_counts_as_run(self):
        self.add_final_run_record(utc(2026, 6, 11, 5, 40))

        dates = self.run_task(sources_tasks.update_live_data, utc(2026, 6, 12, 0, 30), today=False)

        self.assertEqual(self.country_dates(dates)[self.fiji.id], [date(2026, 6, 10)])

    def test_intraday_run_records_do_not_count_as_final_run(self):
        BackgroundTask.objects.create(
            task_id='intraday', name='update_live_data_status_11062026_20_True', created_at=utc(2026, 6, 11, 20, 10))

        self.assertTrue(source_utilities.is_previous_final_live_data_run_missed(utc(2026, 6, 12, 0, 30)))

    def test_qos_run_aggregates_the_local_yesterday(self):
        for country in (self.fiji, self.honduras, self.utc_country):
            sources_models.QoSData.objects.create(
                school=SchoolFactory(country=country), country=country, timestamp=utc(2026, 6, 9, 12),
                date=date(2026, 6, 9), version=1, pulled_at=utc(2026, 6, 10, 4),
            )

        dates = self.run_task(sources_tasks.update_qos_data, utc(2026, 6, 10, 4, 0), today=False)
        self.assertEqual(
            self.country_dates(dates), self.expected([date(2026, 6, 9)], [date(2026, 6, 8)], [date(2026, 6, 9)]))

        BackgroundTask.objects.all().delete()
        dates = self.run_task(sources_tasks.update_qos_data, utc(2026, 6, 10, 13, 0), today=True)
        self.assertEqual(
            self.country_dates(dates), self.expected([date(2026, 6, 11)], [date(2026, 6, 10)], [date(2026, 6, 10)]))


class LocalDayLateDataTestCase(TestCase):
    databases = ['default']

    @classmethod
    def setUpTestData(cls):
        cls.now = utc(2026, 6, 20, 4, 50)
        cls.honduras = CountryFactory(code='HN', iso3_format='HND', timezone=HONDURAS)
        cls.utc_country = CountryFactory(code='UZ', iso3_format='UZB')
        cls.fiji = CountryFactory(code='FJ', iso3_format='FJI', timezone=FIJI)

    def add_qos(self, school, timestamp):
        sources_models.QoSData.objects.create(
            school=school, country=school.country, timestamp=timestamp, date=timestamp.date(), version=1,
            pulled_at=self.now - timedelta(hours=1),
        )

    def add_meter(self, school, timestamp):
        sources_models.DailyCheckAppMeasurementData.objects.create(
            created_at=self.now - timedelta(hours=1), timestamp=timestamp, school_id='external-id',
            giga_id_school=school.giga_id_school, source='DailyCheckApp', pulled_at=self.now - timedelta(hours=1),
        )

    def test_qos_and_meter_rows_are_grouped_by_local_day(self):
        qos_school = SchoolFactory(country=self.honduras)
        meter_school = SchoolFactory(country=self.fiji)
        # 2026-06-15 03:00 UTC is 2026-06-14 21:00 in Honduras
        self.add_qos(qos_school, utc(2026, 6, 15, 3))
        # 2026-06-15 13:00 UTC is 2026-06-16 01:00 in Fiji
        self.add_meter(meter_school, utc(2026, 6, 15, 13))

        school_dates = source_utilities.get_late_live_data_school_dates(self.now)

        self.assertEqual(school_dates, {
            (self.honduras.id, date(2026, 6, 14)): {qos_school.id},
            (self.fiji.id, date(2026, 6, 16)): {meter_school.id},
        })

    def test_newest_late_day_is_today_minus_three_with_timezone(self):
        honduras_school = SchoolFactory(country=self.honduras)
        utc_school = SchoolFactory(country=self.utc_country)
        fiji_school = SchoolFactory(country=self.fiji)
        # Today-2 (2026-06-18) was closed by the 00:30 run with a timezone: not late yet
        self.add_qos(honduras_school, local(HONDURAS, 2026, 6, 18, 12))
        self.add_qos(honduras_school, local(HONDURAS, 2026, 6, 17, 12))
        self.add_qos(utc_school, utc(2026, 6, 18, 12))
        # Meter row of Fiji's 2026-06-18, whose UTC day is the 17th: still today-2 in local days
        self.add_meter(fiji_school, local(FIJI, 2026, 6, 18, 6))

        school_dates = source_utilities.get_late_live_data_school_dates(self.now)

        self.assertEqual(school_dates, {
            (self.honduras.id, date(2026, 6, 17)): {honduras_school.id},
            (self.utc_country.id, date(2026, 6, 18)): {utc_school.id},
        })

    def test_oldest_late_day_east_of_utc_includes_meter_rows_of_the_previous_utc_day(self):
        school = SchoolFactory(country=self.fiji)
        # Oldest late day is today-28 (2026-05-23). Fiji's 2026-05-23 06:00 is 2026-05-22 18:00 UTC
        self.add_meter(school, local(FIJI, 2026, 5, 23, 6))
        # Fiji's 2026-05-22 is older than the oldest late day
        self.add_meter(school, local(FIJI, 2026, 5, 22, 6))

        school_dates = source_utilities.get_late_live_data_school_dates(self.now)

        self.assertEqual(school_dates, {(self.fiji.id, date(2026, 5, 23)): {school.id}})

    def test_late_day_with_timezone_is_reaggregated_in_local_day(self):
        school = SchoolFactory(country=self.honduras)
        late_day = date(2026, 6, 16)
        late_timestamp = local(HONDURAS, 2026, 6, 16, 23, 30)
        RealTimeConnectivityFactory(
            school=school, created=local(HONDURAS, 2026, 6, 16, 10), live_data_source=QOS, connectivity_speed=1000)
        RealTimeConnectivityFactory(
            school=school, created=late_timestamp, live_data_source=QOS, connectivity_speed=3000)
        self.add_qos(school, late_timestamp)

        with patch('proco.core.utils.get_current_datetime_object', return_value=self.now):
            sources_tasks.reaggregate_late_live_data()

        self.assertEqual(
            list(SchoolDailyStatus.objects.filter(school=school).values_list('date', 'connectivity_speed')),
            [(late_day, 2000)],
        )


class LocalDayRecoveryAndLoadersTestCase(TestCase):
    databases = ['default']

    @classmethod
    def setUpTestData(cls):
        cls.fiji = CountryFactory(code='FJ', iso3_format='FJI', timezone=FIJI)
        cls.utc_country = CountryFactory(code='UZ', iso3_format='UZB')

    def test_recovery_of_utc_days_aggregates_the_same_days_in_utc(self):
        days = [datetime(2026, 6, 10), date(2026, 6, 11)]
        self.assertEqual(
            source_utilities.get_local_days_to_aggregate(days, 'UTC', utc(2026, 6, 20)),
            [date(2026, 6, 10), date(2026, 6, 11)],
        )

    def test_recovery_with_timezone_aggregates_the_neighbour_local_day(self):
        self.assertEqual(
            source_utilities.get_local_days_to_aggregate([date(2026, 6, 10)], FIJI, utc(2026, 6, 20)),
            [date(2026, 6, 10), date(2026, 6, 11)],
        )
        self.assertEqual(
            source_utilities.get_local_days_to_aggregate([date(2026, 6, 10)], HONDURAS, utc(2026, 6, 20)),
            [date(2026, 6, 9), date(2026, 6, 10)],
        )

    def test_recovery_skips_an_edge_day_partly_older_than_the_retention(self):
        # Honduras 2026-05-21 starts at 06:00 UTC on the 21st, the re-pulled UTC day: kept.
        # Honduras 2026-05-20 runs from the 20th, older than 30 days and not re-pulled: skipped.
        with self.assertLogs('gigamaps.proco.data_sources.utils', level='WARNING'):
            days = source_utilities.get_local_days_to_aggregate([date(2026, 5, 21)], HONDURAS, utc(2026, 6, 20))
        self.assertEqual(days, [date(2026, 5, 21)])

    def test_recovery_skips_an_edge_day_whose_end_is_older_than_the_retention(self):
        # Honduras 2026-05-11 runs until 06:00 UTC on the 12th, a UTC day not pulled again and already cleaned
        with self.assertLogs('gigamaps.proco.data_sources.utils', level='WARNING'):
            days = source_utilities.get_local_days_to_aggregate(
                [date(2026, 5, 10), date(2026, 5, 11)], HONDURAS, utc(2026, 6, 20))
        self.assertEqual(days, [date(2026, 5, 10)])

        # Fiji 2026-05-12 runs until 12:00 UTC on the 12th, a UTC day not pulled again and already cleaned
        with self.assertLogs('gigamaps.proco.data_sources.utils', level='WARNING'):
            days = source_utilities.get_local_days_to_aggregate(
                [date(2026, 5, 10), date(2026, 5, 11)], FIJI, utc(2026, 6, 20))
        self.assertEqual(days, [date(2026, 5, 11)])

    def test_recovery_skips_an_edge_day_when_the_retention_limit_falls_inside_a_part(self):
        # The retention starts at 03:00 UTC on the 21st. Honduras 2026-05-20 reaches into the 21st
        # until 06:00 UTC, so its first hours of that UTC day are already cleaned and not re-pulled.
        with self.assertLogs('gigamaps.proco.data_sources.utils', level='WARNING'):
            days = source_utilities.get_local_days_to_aggregate([date(2026, 5, 20)], HONDURAS, utc(2026, 6, 20, 3))
        self.assertEqual(days, [])

    def patch_finalize(self, command_module):
        patches = {
            'daily': patch.object(command_module, 'aggregate_real_time_data_to_school_daily_status'),
            'country_daily': patch.object(command_module, 'aggregate_school_daily_to_country_daily'),
            'weekly': patch.object(
                command_module, 'aggregate_school_daily_status_to_school_weekly_status', return_value=True),
            'country_weekly': patch.object(command_module, 'update_country_weekly_status'),
            'call_command': patch.object(command_module, 'call_command'),
            'cache': patch.object(Country, 'invalidate_country_related_cache'),
            'now': patch('proco.core.utils.get_current_datetime_object', return_value=utc(2026, 6, 20)),
        }
        mocks = {name: patcher.start() for name, patcher in patches.items()}
        for patcher in patches.values():
            self.addCleanup(patcher.stop)
        return mocks

    @staticmethod
    def called_dates(mock):
        return sorted(call.args[1] for call in mock.call_args_list)

    def test_qos_dates_recovery_aggregates_the_neighbour_local_day_and_its_iso_week(self):
        mocks = self.patch_finalize(qos_dates_command)

        # 2026-06-14 is a Sunday: in Fiji it also touches Monday 2026-06-15, in the next ISO week
        with patch.object(qos_dates_command, 'sync_qos_realtime_data'):
            call_command(
                qos_dates_command.Command(), '-country_code=FJI', '--aggregate',
                '-start_date=14-06-2026', '-end_date=14-06-2026',
            )

        self.assertEqual(self.called_dates(mocks['daily']), [date(2026, 6, 14), date(2026, 6, 15)])
        self.assertEqual(self.called_dates(mocks['country_daily']), [date(2026, 6, 14), date(2026, 6, 15)])
        self.assertEqual(
            sorted(day.isocalendar()[:2] for day in self.called_dates(mocks['weekly'])), [(2026, 24), (2026, 25)])
        self.assertEqual(mocks['country_weekly'].call_count, 2)

    def test_pcdc_weekly_recovery_aggregates_the_neighbour_local_day_and_its_iso_week(self):
        mocks = self.patch_finalize(pcdc_weekly_command)
        # The command takes the week number of strptime %W, not the ISO week: it starts on this Monday
        monday = date_utilities.get_first_date_of_week(2026, 24)
        wednesday_noon = utc(monday.year, monday.month, monday.day, 12) + timedelta(days=2)
        RealTimeConnectivityFactory(
            school=SchoolFactory(country=self.fiji), created=wednesday_noon, live_data_source=METER)

        call_command(pcdc_weekly_command.Command(), '-start_week_no=24', '-end_week_no=24', '-year=2026')

        # In Fiji, the pulled Sunday also touches the next Monday, in the next ISO week
        next_monday = monday + timedelta(days=7)
        self.assertEqual(self.called_dates(mocks['daily']), [monday + timedelta(days=day) for day in range(8)])
        self.assertEqual(
            sorted(day.isocalendar()[:2] for day in self.called_dates(mocks['weekly'])),
            [monday.isocalendar()[:2], next_monday.isocalendar()[:2]],
        )
        self.assertEqual(mocks['country_weekly'].call_count, 2)

    def test_daily_check_app_loader_finalizes_the_local_today(self):
        for country in (self.fiji, self.utc_country):
            sources_models.DailyCheckAppMeasurementData.objects.create(
                created_at=utc(2026, 6, 10, 13), timestamp=utc(2026, 6, 10, 13), school_id='external-id',
                country_code=country.code, source='DailyCheckApp', pulled_at=utc(2026, 6, 10, 13),
            )

        with patch('proco.core.utils.get_current_datetime_object', return_value=utc(2026, 6, 10, 13)), \
                patch.object(sources_tasks, 'load_data_from_daily_check_app_api'), \
                patch.object(sources_tasks, 'finalize_previous_day_data') as finalize_mock:
            sources_api.DailyCheckAppLoaderViewSet().get(request=None)

        called = {call.args[1]: call.args[2] for call in finalize_mock.call_args_list}
        self.assertEqual(called, {self.fiji.id: date(2026, 6, 11), self.utc_country.id: date(2026, 6, 10)})

    def test_qos_loader_finalizes_the_local_day_of_the_latest_measurement(self):
        for country in (self.fiji, self.utc_country):
            sources_models.QoSData.objects.create(
                school=SchoolFactory(country=country), country=country, timestamp=utc(2026, 6, 10, 13),
                date=date(2026, 6, 10), version=1, pulled_at=utc(2026, 6, 10, 14),
            )

        with patch.object(sources_tasks, 'load_data_from_qos_apis'), \
                patch.object(sources_tasks, 'finalize_previous_day_data') as finalize_mock:
            sources_api.QoSLoaderViewSet().get(request=None)

        called = {call.args[1]: call.args[2] for call in finalize_mock.call_args_list}
        self.assertEqual(called, {self.fiji.id: date(2026, 6, 11), self.utc_country.id: date(2026, 6, 10)})
