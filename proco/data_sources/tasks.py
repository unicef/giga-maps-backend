import hashlib
import json
import logging
import os
import uuid
from collections import defaultdict
from datetime import timedelta, datetime
from django.utils import timezone
import requests
from celery import chain, chord, group, current_task
from celery.exceptions import SoftTimeLimitExceeded
from django.apps import apps
from django.conf import settings
from django.contrib.gis.geos import Point
from django.core.exceptions import ImproperlyConfigured
from django.core.management import call_command
from django.core.cache import cache
from django.db import connection, transaction
from django.db.models import Max, Q
from django.db.utils import DataError
from django.utils.dateparse import parse_datetime
from requests.exceptions import HTTPError
from rest_framework import status

from proco.accounts import utils as account_utilities
from proco.background import utils as background_task_utilities
from proco.background.models import BackgroundTask
from proco.connection_statistics import models as statistics_models
from proco.connection_statistics.config import app_config as statistics_configs
from proco.connection_statistics.utils import (
    aggregate_real_time_data_to_school_daily_status,
    aggregate_school_daily_status_to_school_weekly_status,
    aggregate_school_daily_to_country_daily,
    update_country_weekly_status, )
from proco.core import utils as core_utilities
from proco.core.config import app_config as core_configs
from proco.custom_auth import models as auth_models
from proco.custom_auth.utils import get_user_emails_for_permissions
from proco.data_sources import models as sources_models
from proco.data_sources import utils as source_utilities
from proco.data_sources.config import app_config as sources_config
from proco.data_sources.constants import SOFT_TIME_LIMIT, TIME_LIMIT
from proco.data_sources.models import QoSData
from proco.entities.models import EntityType, Entity
from proco.locations.models import Country, CountryAdminMetadata
from proco.schools.models import School
from proco.taskapp import app
from proco.utils.dates import format_date
from proco.utils.slack_notification_service import SlackNotificationService
from proco.utils.slack_notification_utils import (
    calculate_school_master_delta_changes, compare_target_model_changes, format_changes_for_slack
)
from proco.utils.tasks import populate_school_new_fields_task

logger = logging.getLogger('gigamaps.' + __name__)


def normalize_coverage_type(value):
    coverage_type = statistics_models.SchoolWeeklyStatus.COVERAGE_UNKNOWN
    if not core_utilities.is_blank_string(value):
        coverage_type_in_lower = str(value).lower().strip()
        coverage_type_choices = dict(statistics_models.SchoolWeeklyStatus.COVERAGE_TYPES).keys()
        if coverage_type_in_lower in coverage_type_choices:
            coverage_type = coverage_type_in_lower
        elif coverage_type_in_lower in ['no service', 'no coverage', 'no']:
            coverage_type = statistics_models.SchoolWeeklyStatus.COVERAGE_NO
    return coverage_type


def get_coverage_status_from_type(coverage_type):
    return {
        statistics_models.SchoolWeeklyStatus.COVERAGE_5G: 'good',
        statistics_models.SchoolWeeklyStatus.COVERAGE_4G: 'good',
        statistics_models.SchoolWeeklyStatus.COVERAGE_3G: 'moderate',
        statistics_models.SchoolWeeklyStatus.COVERAGE_2G: 'moderate',
        statistics_models.SchoolWeeklyStatus.COVERAGE_NO: 'no',
    }.get(coverage_type, 'unknown')


def normalize_boolean_field_value(value):
    if value is True or value is False or value is None:
        return value
    if core_utilities.is_blank_string(value):
        return None

    normalized_value = str(value).lower().strip()
    if normalized_value in core_configs.true_choices:
        return True
    if normalized_value in ['false', 'no', '0']:
        return False
    if normalized_value in ['unknown', 'null', 'none', 'n/a', 'na']:
        return None
    return value


def normalize_defaults_for_model_fields(defaults, model_field_map):
    for field_name, value in defaults.items():
        field = model_field_map.get(field_name)
        if field and field.get_internal_type() == 'BooleanField':
            defaults[field_name] = normalize_boolean_field_value(value)
    return defaults


@app.task
def finalize_task():
    return 'Done'


def load_data_from_school_master_apis(country_iso3_format=None):
    """
    Background task which handles School Master Data source changes from APIs to PROCO DB

    Execution Frequency: Once in a week
    """
    logger.info('Starting loading the school master data from API to DB.')

    errors = []
    ds_settings = settings.DATA_SOURCE_CONFIG.get('SCHOOL_MASTER')
    share_name = ds_settings['SHARE_NAME']
    schema_name = ds_settings['SCHEMA_NAME']
    dashboard_url = ds_settings['DASHBOARD_URL']
    country_codes_for_exclusion = ds_settings['COUNTRY_EXCLUSION_LIST']

    profile_json = {
        'shareCredentialsVersion': ds_settings.get('SHARE_CREDENTIALS_VERSION', 1),
        'endpoint': ds_settings.get('ENDPOINT'),
        'bearerToken': ds_settings.get('BEARER_TOKEN'),
        'expirationTime': ds_settings.get('EXPIRATION_TIME')
    }
    profile_file = os.path.join(
        settings.BASE_DIR,
        'school_master_profile_{dt}.share'.format(
            dt=format_date(core_utilities.get_current_datetime_object())
        )
    )
    open(profile_file, 'w').write(json.dumps(profile_json))

    # Create a SharingClient.
    try:
        client = source_utilities.ProcoSharingClient(profile_file)
        school_master_share = client.get_share(share_name)
    except HTTPError as ex:
        logger.warning('Failed to get School Master share [HTTP {0}]: {1}'.format(
            getattr(ex.response, 'status_code', 'error'), ex))
        school_master_share = None
    except Exception as ex:
        logger.warning('Failed to get School Master share: {0}'.format(ex))
        school_master_share = None

    changes_for_countries = {}
    deleted_schools = []

    if school_master_share:
        school_master_schema = client.get_schema(school_master_share, schema_name)

        if school_master_schema:
            schema_tables = client.list_tables(school_master_schema)

            logger.debug('All tables ready to access: {0}'.format(schema_tables))

            school_master_fields = [f.name for f in sources_models.SchoolMasterData._meta.get_fields()]

            for schema_table in schema_tables:
                logger.debug('#' * 10)
                logger.debug('Table: %s', schema_table)

                if country_iso3_format and country_iso3_format != schema_table.name:
                    continue

                if len(country_codes_for_exclusion) > 0 and schema_table.name in country_codes_for_exclusion:
                    logger.warning('Country with ISO3 Format ({0}) configured to exclude from School Master data pull. '
                                   'Hence skipping the load for this country code.'.format(schema_table.name))
                    continue

                try:
                    source_utilities.sync_school_master_data(
                        profile_file, share_name, schema_name, schema_table.name, changes_for_countries,
                        deleted_schools, school_master_fields)
                except (HTTPError, DataError, ValueError) as ex:
                    logger.warning('Exception caught for "{0}": {1}'.format(schema_table.name, str(ex)))
                except Exception as ex:
                    logger.warning('Exception caught for "{0}": {1}'.format(schema_table.name, str(ex)))

        else:
            logger.warning('School Master schema ({0}) does not exist to use for share ({1}).'.format(schema_name,
                                                                                                    share_name))
    else:
        logger.warning('School Master share ({0}) does not exist to use.'.format(share_name))

    try:
        os.remove(profile_file)
    except OSError:
        pass

    has_data_changes = len(list(filter(lambda val: val, list(changes_for_countries.values())))) > 0

    if has_data_changes or len(errors) > 0 or len(deleted_schools) > 0:
        # 2. For Change Detection:
        # a) When a change is detected in the external data source (School master data source),
        # then system should trigger an email notification to the designated editor and publisher.
        # b) The email notification should include information about name of the changed data source and
        # a link to the interface in which reviewer can view the updated data.

        editors_and_publishers = get_user_emails_for_permissions([
            auth_models.RolePermission.CAN_UPDATE_SCHOOL_MASTER_DATA,
            auth_models.RolePermission.CAN_PUBLISH_SCHOOL_MASTER_DATA,
        ])

        if len(editors_and_publishers) > 0:
            email_subject = sources_config.school_master_update_email_subject_format % (
                core_utilities.get_project_title()
            )

            email_message = sources_config.school_master_update_email_message_format
            delete_msg = ''

            if len(deleted_schools) > 0:
                if len(deleted_schools) > 5:
                    delete_msg = """

                    Deleted schools count: {0}
                    """.format(len(deleted_schools))
                else:
                    delete_msg = """

                    Deleted school details from school master data source:
                        {0}
                    """.format('\n'.join(deleted_schools))

            error_msg = ''
            if len(errors) > 0:
                error_msg = """

                Few records failed due to the following errors in the School Master Data Source. We kindly request you to correct these errors so that the skipped records will be available for preview and publish next time:

                {}
                """.format('\n'.join(['{0}) {1}'.format(index, errors[index]) for index in range(len(errors))]))
            email_message = email_message.format(
                delete_msg=delete_msg,
                dashboard_url='Dashboard url: {}'.format(dashboard_url) if dashboard_url else '',
                error_msg=error_msg,
            )

            email_content = {'subject': email_subject, 'message': email_message}
            account_utilities.send_email_over_mailjet_service(editors_and_publishers, **email_content)

        # Send Slack Notification
        for country_iso3_format, _ in changes_for_countries.items():
            send_school_master_data_change_slack_notification.delay(country_iso3_format)


def get_school_master_country_task_key(task_name, country_ids, published_at=None):
    """
    get_school_master_country_task_key
        Build the BackgroundTask name of a School Master publish task for a list of countries.
        Without published_at the name is per clock hour, so a second run for the same countries in the same hour
        is skipped. With published_at (one country publish request) the name is unique per request.
        Names longer than BackgroundTask.name allows use a hash of the country ids instead.

    :param task_name: Name of the task
    :param country_ids: List of country ids
    :param published_at: DateTime of the country publish request
    :return: Task key
    """
    current_time = format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H')
    ids = '_'.join([str(c_id) for c_id in country_ids])
    suffix = '_at_{0}'.format(published_at.strftime('%Y%m%d%H%M%S%f')) if published_at else ''

    task_key = '{0}_status_{1}_country_ids_{2}{3}'.format(task_name, current_time, ids, suffix)
    if len(task_key) > BackgroundTask._meta.get_field('name').max_length:
        ids = hashlib.sha256(ids.encode('utf-8')).hexdigest()
        task_key = '{0}_status_{1}_country_ids_{2}{3}'.format(task_name, current_time, ids, suffix)
    return task_key


def get_school_master_publish_task_details(row_kind, row=None, country_ids=None, published_at=None):
    """
    get_school_master_publish_task_details
        BackgroundTask name and description of handle_published/handle_deleted_school_master_data_row,
        for a list of countries, for one row or for every row

    :param row_kind: 'published' or 'deleted'
    :param row: SchoolMasterData instance
    :param country_ids: List of country ids
    :param published_at: DateTime of the country publish request
    :return: Tuple of task key and task description
    """
    task_name = 'handle_{0}_school_master_data_row'.format(row_kind)

    if country_ids and len(country_ids) > 0:
        return (
            get_school_master_country_task_key(task_name, country_ids, published_at=published_at),
            'Handle {0} school master data rows for countries'.format(row_kind),
        )

    current_time = format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H')
    if row:
        return (
            '{0}_status_{1}_row_id_{2}'.format(task_name, current_time, row.id),
            'Handle {0} school master data row for single record'.format(row_kind),
        )
    return '{0}_status_{1}'.format(task_name, current_time), 'Handle {0} school master data rows'.format(row_kind)


def parse_published_at(published_at):
    """
    parse_published_at
        Celery sends the task kwargs as JSON, so published_at can arrive as an ISO 8601 string

    :param published_at: DateTime instance, ISO 8601 string or None
    :return: DateTime instance or None
    """
    if published_at and not isinstance(published_at, datetime):
        parsed_published_at = parse_datetime(published_at)
        if parsed_published_at is None:
            logger.warning('Invalid published_at "%s" ignored, handling every published row.', published_at)
        return parsed_published_at
    return published_at


def filter_school_master_rows_to_handle(queryset, row=None, country_ids=None, published_at=None):
    """
    filter_school_master_rows_to_handle
        Limit the rows a School Master publish task handles to one row, to a list of countries and/or to the
        rows of one country publish request

    :param queryset: SchoolMasterData queryset
    :param row: SchoolMasterData instance
    :param country_ids: List of country ids
    :param published_at: DateTime of the country publish request
    :return: SchoolMasterData queryset
    """
    if row:
        queryset = queryset.filter(pk=row.id)

    if country_ids and len(country_ids) > 0:
        queryset = queryset.filter(country_id__in=country_ids)

    if published_at:
        queryset = queryset.filter(published_at=published_at)
    return queryset


@app.task(soft_time_limit=3 * 55 * 60, time_limit=3 * 60 * 60)
def handle_published_school_master_data_row(published_row=None, country_ids=None, publish_source='auto_publish',
                                            published_at=None):
    """
    Background task to handle all the published rows of school master data source.
    With published_at (country publish from the admin portal) only the rows published by that request are handled.

    Execution Frequency: Every 12 hours
    """
    logger.info('Handling the published school master data rows.')

    environment_map = {
        'urban': 'urban',
        'urbana': 'urban',
        'rural': 'rural',
    }
    change_summary = {}
    published_at = parse_published_at(published_at)

    task_key, task_description = get_school_master_publish_task_details(
        'published', row=published_row, country_ids=country_ids, published_at=published_at)

    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(
        task_id, task_key, task_description)

    if task_instance:
        try:
            logger.debug('Not found running job for published rows handler task: {}'.format(task_key))
            updated_school_ids = []
            created_school_ids = []
            processed_rows_count = 0

            new_published_records = sources_models.SchoolMasterData.objects.filter(
                status=sources_models.SchoolMasterData.ROW_STATUS_PUBLISHED, is_read=False,
            ).select_related('country', 'school', 'school__admin1', 'school__admin2', 'school__last_weekly_status')

            new_published_records = filter_school_master_rows_to_handle(
                new_published_records, row=published_row, country_ids=country_ids, published_at=published_at)

            task_instance.info('Total published records to update: {}'.format(new_published_records.count()))

            for data_chunk in core_utilities.queryset_iterator(new_published_records, chunk_size=100, print_msg=False):
                for row in data_chunk:
                    try:
                        # Detecting changes for Slack Notification
                        country_code = row.country.iso3_format
                        if country_code not in change_summary:
                            change_summary[country_code] = {
                                'country_name': row.country.name,
                                'school_model_changes': defaultdict(),
                                'school_weekly_changes': defaultdict(),
                                'rt_registration_changes': defaultdict(),
                                'pulled_at_datetime': None,
                                'new_schools': 0,
                                'updated_schools': 0,
                                'deleted_schools': 0
                            }
                        # Read before the row and its school are updated below; counted only once the
                        # row is saved, so a row that fails or is cut by the time limit is not reported
                        is_new_school = row.school_id is None
                        is_deleted_row = row.status == sources_models.SchoolMasterData.ROW_STATUS_DELETED
                        school_changes = compare_target_model_changes(row, row.school)

                        environment = row.school_area_type.lower() if not core_utilities.is_blank_string(
                            row.school_area_type) else ''
                        environment = environment_map.get(environment, '')

                        admin1_instance = None
                        if not core_utilities.is_blank_string(row.admin1_id_giga):
                            admin1_instance = CountryAdminMetadata.objects.filter(
                                country=row.country,
                                giga_id_admin=row.admin1_id_giga,
                                layer_name=CountryAdminMetadata.LAYER_NAME_ADMIN1,
                            ).first()

                        admin2_instance = None
                        if not core_utilities.is_blank_string(row.admin2_id_giga):
                            admin2_instance = CountryAdminMetadata.objects.filter(
                                country=row.country,
                                giga_id_admin=row.admin2_id_giga,
                                layer_name=CountryAdminMetadata.LAYER_NAME_ADMIN2,
                            ).first()

                        school, created = School.objects.update_or_create(
                            giga_id_school=row.school_id_giga,
                            country=row.country,
                            defaults={
                                'external_id': row.school_id_govt,
                                'name': row.school_name,
                                'geopoint': Point(x=row.longitude, y=row.latitude),
                                'education_level': '' if core_utilities.is_blank_string(
                                    row.education_level) else row.education_level,
                                'education_level_govt': row.education_level_govt,
                                'environment': environment,
                                'school_type': '' if core_utilities.is_blank_string(
                                    row.school_funding_type) else row.school_funding_type,
                                'is_verified_school': row.is_verified_school,
                                'establishment_year': row.school_establishment_year,
                                'admin1': admin1_instance,
                                'admin2': admin2_instance,
                            },
                        )

                        date = core_utilities.get_current_datetime_object().date()
                        school_weekly = statistics_models.SchoolWeeklyStatus.objects.filter(
                            school=school, week=date.isocalendar()[1], year=date.isocalendar()[0],
                        ).last()

                        if not school_weekly:
                            school_weekly = statistics_models.SchoolWeeklyStatus.objects.filter(school=school).last()

                            if school_weekly:
                                # copy latest available one
                                school_weekly.id = None
                                school_weekly.year = date.isocalendar()[0]
                                school_weekly.week = date.isocalendar()[1]
                                school_weekly.modified = core_utilities.get_current_datetime_object()
                                school_weekly.created = core_utilities.get_current_datetime_object()

                                school_weekly.connectivity_speed = None
                                school_weekly.connectivity_upload_speed = None
                                school_weekly.connectivity_latency = None
                                school_weekly.roundtrip_time = None
                                school_weekly.jitter_download = None
                                school_weekly.jitter_upload = None
                                school_weekly.rtt_packet_loss_pct = None
                                school_weekly.connectivity_speed_probe = None
                                school_weekly.connectivity_upload_speed_probe = None
                                school_weekly.connectivity_latency_probe = None
                                school_weekly.connectivity_speed_mean = None
                                school_weekly.connectivity_upload_speed_mean = None
                            else:
                                school_weekly = statistics_models.SchoolWeeklyStatus.objects.create(
                                    school=school,
                                    year=date.isocalendar()[0],
                                    week=date.isocalendar()[1],
                                )

                        school_weekly.num_students = row.num_students
                        school_weekly.num_teachers = row.num_teachers
                        school_weekly.num_classroom = row.num_classrooms
                        school_weekly.num_latrines = row.num_latrines
                        school_weekly.running_water = False \
                            if core_utilities.is_blank_string(row.water_availability) \
                            else str(row.water_availability).lower() in core_configs.true_choices
                        school_weekly.electricity_availability = False \
                            if core_utilities.is_blank_string(row.electricity_availability) \
                            else str(row.electricity_availability).lower() in core_configs.true_choices
                        school_weekly.computer_lab = False \
                            if core_utilities.is_blank_string(row.computer_lab) \
                            else str(row.computer_lab).lower() in core_configs.true_choices
                        school_weekly.num_computers = row.num_computers

                        if (core_utilities.is_blank_string(row.connectivity_govt) or
                            str(row.connectivity_govt).lower() == 'unknown'):
                            school_weekly.connectivity = None
                        else:
                            school_weekly.connectivity = str(row.connectivity_govt).lower() in core_configs.true_choices

                        school_weekly.connectivity_type = row.connectivity_type_govt or 'unknown'

                        if core_utilities.is_blank_string(row.cellular_coverage_availability):
                            school_weekly.coverage_availability = None
                        else:
                            school_weekly.coverage_availability = str(
                                row.cellular_coverage_availability).lower() in core_configs.true_choices

                        school_weekly.coverage_type = normalize_coverage_type(row.cellular_coverage_type)

                        school_weekly.download_speed_contracted = row.download_speed_contracted
                        school_weekly.num_computers_desired = row.num_computers_desired
                        school_weekly.electricity_type = row.electricity_type
                        school_weekly.num_adm_personnel = row.num_adm_personnel

                        school_weekly.fiber_node_distance = row.fiber_node_distance
                        school_weekly.microwave_node_distance = row.microwave_node_distance

                        school_weekly.schools_within_1km = row.schools_within_1km
                        school_weekly.schools_within_2km = row.schools_within_2km
                        school_weekly.schools_within_3km = row.schools_within_3km

                        school_weekly.nearest_lte_distance = row.nearest_LTE_distance
                        school_weekly.nearest_umts_distance = row.nearest_UMTS_distance
                        school_weekly.nearest_gsm_distance = row.nearest_GSM_distance
                        school_weekly.nearest_nr_distance = row.nearest_NR_distance

                        school_weekly.pop_within_1km = row.pop_within_1km
                        school_weekly.pop_within_2km = row.pop_within_2km
                        school_weekly.pop_within_3km = row.pop_within_3km

                        school_weekly.school_data_source = row.school_data_source
                        school_weekly.school_data_collection_year = row.school_data_collection_year
                        school_weekly.school_data_collection_modality = row.school_data_collection_modality
                        school_weekly.school_location_ingestion_timestamp = row.school_location_ingestion_timestamp
                        school_weekly.connectivity_govt_ingestion_timestamp = row.connectivity_govt_ingestion_timestamp
                        school_weekly.connectivity_govt_collection_year = row.connectivity_govt_collection_year
                        school_weekly.disputed_region = False if core_utilities.is_blank_string(
                            row.disputed_region) else str(row.disputed_region).lower() in core_configs.true_choices

                        download_speed_benchmark = row.download_speed_benchmark
                        if download_speed_benchmark:
                            # convert Mbps to bps
                            school_weekly.download_speed_benchmark = download_speed_benchmark * 1000 * 1000

                        school_weekly.num_students_girls = row.num_students_girls
                        school_weekly.num_students_boys = row.num_students_boys
                        school_weekly.num_students_other = row.num_students_other
                        school_weekly.num_teachers_female = row.num_teachers_female
                        school_weekly.num_teachers_male = row.num_teachers_male
                        school_weekly.num_tablets = row.num_tablets
                        school_weekly.num_robotic_equipment = row.num_robotic_equipment

                        school_weekly.computer_availability = None \
                            if core_utilities.is_blank_string(row.computer_availability) \
                            else str(row.computer_availability).lower() in core_configs.true_choices
                        school_weekly.teachers_trained = None \
                            if core_utilities.is_blank_string(row.teachers_trained) \
                            else str(row.teachers_trained).lower() in core_configs.true_choices
                        school_weekly.sustainable_business_model = None \
                            if core_utilities.is_blank_string(row.sustainable_business_model) \
                            else str(row.sustainable_business_model).lower() in core_configs.true_choices
                        school_weekly.device_availability = None \
                            if core_utilities.is_blank_string(row.device_availability) \
                            else str(row.device_availability).lower() in core_configs.true_choices

                        school_weekly.building_id_govt = row.building_id_govt
                        school_weekly.num_schools_per_building = row.num_schools_per_building

                        school_weekly.save()

                        rt_registered = None
                        if (
                            not core_utilities.is_blank_string(row.connectivity_RT) and
                            row.connectivity_RT_ingestion_timestamp is not None
                        ):
                            rt_registered = str(row.connectivity_RT).lower() in core_configs.true_choices

                        if rt_registered is not None:
                            school_rt_qs = statistics_models.SchoolRealTimeRegistration.objects.filter(school=school)
                            if school_rt_qs.exists():
                                school_rt_instance = school_rt_qs.order_by('-created').first()

                                school_rt_instance.rt_registered = rt_registered
                                school_rt_instance.rt_registration_date = row.connectivity_RT_ingestion_timestamp
                                school_rt_instance.rt_source = row.connectivity_RT_datasource

                                school_rt_instance.save()
                            else:
                                statistics_models.SchoolRealTimeRegistration.objects.create(
                                    school=school,
                                    rt_registered=rt_registered,
                                    rt_registration_date=row.connectivity_RT_ingestion_timestamp,
                                    rt_source=row.connectivity_RT_datasource,
                                )

                        row.is_read = True
                        row.school = school
                        row.save()

                        updated_school_ids.append(school.id)
                        if created:
                            created_school_ids.append(school.id)
                        add_published_row_to_change_summary(
                            change_summary[country_code], is_new_school, is_deleted_row, school_changes,
                        )

                        processed_rows_count += 1
                        if processed_rows_count % 1000 == 0:
                            task_instance.info(
                                'Processed {0} published school master records.'.format(processed_rows_count)
                            )
                    except SoftTimeLimitExceeded:
                        # The limit can hit while row.save() waits on the DB, after the row is already stored
                        # as read: record it here, as no later run will pick it up again
                        if is_school_master_row_saved_as_read(row) and school.id not in updated_school_ids:
                            updated_school_ids.append(school.id)
                            add_published_row_to_change_summary(
                                change_summary[country_code], is_new_school, is_deleted_row, school_changes,
                            )
                            processed_rows_count += 1
                        raise
                    except Exception as ex:
                        logger.error('Error reported on publishing: {0}'.format(ex))
                        logger.error('Record: {0}'.format(row.__dict__))
                        task_instance.info('Error reported for ID ({0}) on publishing: {1}'.format(row.id, ex))

            queue_populate_school_new_fields(updated_school_ids)

            # for new_school_id in created_school_ids:
            #     # As it's a new school added through School Master record publishing, add the school to search index
            #     cmd_args = ['--update_index', '-school_id={0}'.format(new_school_id)]
            #     call_command('index_rebuild_schools', *cmd_args)

            send_slack_notifications(change_summary, publish_source=publish_source)
            background_task_utilities.task_on_complete(task_instance)
        except SoftTimeLimitExceeded:
            # Rows processed so far are already marked is_read=True and won't be picked up again,
            # so their schools must be sent to populate now
            queue_populate_school_new_fields(updated_school_ids)
            task_instance.info('Stopped on soft time limit after {0} published records.'.format(processed_rows_count))
            send_slack_notifications_after_soft_time_limit(change_summary, publish_source)
            background_task_utilities.task_on_complete(task_instance)
            raise
        except Exception as e:
            raise
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


# The hard limit must be later than the soft one: with equal limits the worker is killed right
# after the soft signal and the stop handler below never gets to run
@app.task(soft_time_limit=2 * 55 * 60, time_limit=2 * 60 * 60)
def handle_deleted_school_master_data_row(deleted_row=None, country_ids=None, publish_source='auto_publish',
                                          published_at=None):
    """
    Background task to handle all the deleted rows of school master data source.
    With published_at (country publish from the admin portal) only the rows published by that request are handled.

    Execution Frequency: Every day
    """
    change_summary = {}
    logger.info('Handling the deleted school master data rows.')
    published_at = parse_published_at(published_at)

    task_key, task_description = get_school_master_publish_task_details(
        'deleted', row=deleted_row, country_ids=country_ids, published_at=published_at)

    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key, task_description)

    if task_instance:
        logger.debug('Not found running job for deleted rows handler: {}'.format(task_key))
        new_deleted_records = sources_models.SchoolMasterData.objects.filter(
            status=sources_models.SchoolMasterData.ROW_STATUS_DELETED_PUBLISHED,
            is_read=False,
            school__isnull=False,
        )

        new_deleted_records = filter_school_master_rows_to_handle(
            new_deleted_records, row=deleted_row, country_ids=country_ids, published_at=published_at)

        current_date = core_utilities.get_current_datetime_object()
        task_instance.info('Total records to update: {}'.format(new_deleted_records.count()))

        try:
            for data_chunk in core_utilities.queryset_iterator(new_deleted_records, chunk_size=1000):
                for row in data_chunk:
                    try:
                        country_code = row.country.iso3_format
                        if country_code not in change_summary:
                            change_summary[country_code] = {
                                'country_name': row.country.name,
                                'school_model_changes': defaultdict(),
                                'school_weekly_changes': defaultdict(),
                                'rt_registration_changes': defaultdict(),
                                'pulled_at_datetime': None,
                                'new_schools': 0,
                                'updated_schools': 0,
                                'deleted_schools': 0,
                            }

                        row.school.delete()

                        statistics_models.SchoolWeeklyStatus.objects.filter(school=row.school).update(
                            deleted=current_date,
                        )

                        statistics_models.SchoolDailyStatus.objects.filter(school=row.school).update(
                            deleted=current_date,
                        )

                        statistics_models.SchoolRealTimeRegistration.objects.filter(school=row.school).update(
                            deleted=current_date,
                        )

                        row.is_read = True
                        row.save()
                        # Deleted Schools, counted only once the row is saved
                        change_summary[country_code]['deleted_schools'] += 1

                    except SoftTimeLimitExceeded:
                        # The limit can hit while row.save() waits on the DB, after the row is already stored
                        # as read: count it here, as no later run will report it
                        if is_school_master_row_saved_as_read(row):
                            change_summary[country_code]['deleted_schools'] += 1
                        raise
                    except Exception as ex:
                        logger.error('Error reported on deletion: {0}'.format(ex))
                        logger.error('Record: {0}'.format(row.__dict__))
                        task_instance.info('Error reported for ID ({0}) on deletion: {1}'.format(row.id, ex))
        except SoftTimeLimitExceeded:
            # Rows deleted so far are already marked is_read=True, so no later run will report them
            task_instance.info('Stopped on soft time limit. Remaining records: {0}'.format(
                new_deleted_records.count(),
            ))
            send_slack_notifications_after_soft_time_limit(change_summary, publish_source)
            background_task_utilities.task_on_complete(task_instance)
            raise

        task_instance.info('Remaining records: {}'.format(new_deleted_records.count()))
        send_slack_notifications(change_summary, publish_source=publish_source)
        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task
def email_reminder_to_editor_and_publisher_for_review_waiting_records():
    """
    Background task which send the Email reminders to Editor and Publisher if
    there are School Master records which are waiting for the review from
    more than 48 hours

    Execution Frequency: Every day only once
    """
    task_key = 'email_reminder_to_editor_and_publisher_for_review_waiting_records_status_{current_time}'.format(
        current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y'))
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(
        task_id, task_key, 'Send reminder email to Editor and Publisher to review the school master rows')

    if task_instance:
        task_instance.info('Not found running job for reminder email task: {}'.format(task_key))

        ds_settings = settings.DATA_SOURCE_CONFIG.get('SCHOOL_MASTER')
        review_grace_period = core_utilities.convert_to_int(ds_settings['REVIEW_GRACE_PERIOD_IN_HRS'], default='48')

        logger.info('Sending email reminder to Editor/Publisher if records are waiting for more '
                    'than {0} hrs'.format(review_grace_period))
        task_instance.info('Sending email reminder to Editor/Publisher if records are waiting for '
                           'more than {0} hrs'.format(review_grace_period))

        if not settings.ENABLED_DATA_SOURCES_EMAILS:
            logger.error('School Master data source email notification is disabled.')
            task_instance.info('ERROR: School Master data source email notification is disabled.')
        elif (
            core_utilities.is_blank_string(settings.ANYMAIL.get('MAILJET_API_KEY')) or
            core_utilities.is_blank_string(settings.ANYMAIL.get('MAILJET_SECRET_KEY'))
        ):
            logger.error('MailJet creds are not configured to send the email. Hence email notification is disabled.')
            task_instance.info('ERROR: MailJet creds are not configured to send the email. Hence email notification is '
                               'disabled.')
        else:
            current_time = core_utilities.get_current_datetime_object()
            check_time = current_time - timedelta(hours=review_grace_period)
            email_user_list = []

            # If there are records for all editor to review which collected date is more than 48 hrs
            has_records_to_review_for_all_editors = sources_models.SchoolMasterData.objects.filter(
                status=sources_models.SchoolMasterData.ROW_STATUS_DRAFT,
                modified__lt=check_time,
            ).exists()

            # If there are records for all publishers to review which are sent to publishers
            # to publish more than 48 hrs back
            has_records_to_review_for_all_publishers = sources_models.SchoolMasterData.objects.filter(
                status__in=[
                    sources_models.SchoolMasterData.ROW_STATUS_DRAFT_LOCKED,
                    sources_models.SchoolMasterData.ROW_STATUS_DELETED,
                ],
                is_read=False,
                modified__lt=check_time,
            ).exists()

            # If it has records for all editors and publishers to review than send the reminder email to all
            if has_records_to_review_for_all_editors and has_records_to_review_for_all_publishers:
                logger.info('All Editors and Publishers has records to review')
                task_instance.info('All Editors and Publishers has records to review')
                email_user_list.extend(get_user_emails_for_permissions([
                    auth_models.RolePermission.CAN_UPDATE_SCHOOL_MASTER_DATA,
                    auth_models.RolePermission.CAN_PUBLISH_SCHOOL_MASTER_DATA,
                ]))
            else:
                # If all editors have records to review, then send reminder email
                if has_records_to_review_for_all_editors:
                    logger.info('All Editors has records to review')
                    task_instance.info('All Editors has records to review')
                    email_user_list.extend(
                        get_user_emails_for_permissions([auth_models.RolePermission.CAN_UPDATE_SCHOOL_MASTER_DATA]))
                else:
                    # Else send the email to those editors who have updated the DRAFT records but not touched
                    # it in last 48 hrs
                    editor_ids_who_has_old_updated_records = list(sources_models.SchoolMasterData.objects.filter(
                        status=sources_models.SchoolMasterData.ROW_STATUS_UPDATED_IN_DRAFT,
                        modified__lt=check_time,
                    ).values_list('modified_by_id', flat=True).order_by('modified_by_id').distinct('modified_by_id'))

                    if len(editor_ids_who_has_old_updated_records) > 0:
                        logger.info('Only few Editors has records to review')
                        task_instance.info('Only few Editors has records to review')
                        email_user_list.extend(
                            get_user_emails_for_permissions(
                                [auth_models.RolePermission.CAN_UPDATE_SCHOOL_MASTER_DATA],
                                ids_to_filter=editor_ids_who_has_old_updated_records)
                        )

                # If all publishers have records to review, then send reminder email to all
                if has_records_to_review_for_all_publishers:
                    logger.info('All Publishers has records to review')
                    task_instance.info('All Publishers has records to review')
                    email_user_list.extend(
                        get_user_emails_for_permissions([auth_models.RolePermission.CAN_PUBLISH_SCHOOL_MASTER_DATA]))
                else:
                    # Else send the email to those publishers who have updated the records
                    # but not touched it in last 48 hrs
                    publisher_ids_who_has_old_updated_records = list(sources_models.SchoolMasterData.objects.filter(
                        status=sources_models.SchoolMasterData.ROW_STATUS_UPDATED_IN_DRAFT_LOCKED,
                        modified__lt=check_time,
                    ).values_list('modified_by_id', flat=True).order_by('modified_by_id').distinct('modified_by_id'))

                    if len(publisher_ids_who_has_old_updated_records) > 0:
                        logger.info('Only few Publishers has records to review')
                        task_instance.info('Only few Publishers has records to review')
                        email_user_list.extend(
                            get_user_emails_for_permissions(
                                [auth_models.RolePermission.CAN_PUBLISH_SCHOOL_MASTER_DATA],
                                ids_to_filter=publisher_ids_who_has_old_updated_records)
                        )

            if len(email_user_list) > 0:
                # Get the unique email IDs so it sends only 1 email
                unique_email_ids = set(email_user_list)

                email_subject = sources_config.school_master_records_to_review_email_subject_format % (
                    core_utilities.get_project_title()
                )

                dashboard_url = ds_settings['DASHBOARD_URL']
                email_message = sources_config.school_master_records_to_review_email_message_format.format(
                    dashboard_url='Dashboard url: {}'.format(dashboard_url) if dashboard_url else '',
                )

                email_content = {'subject': email_subject, 'message': email_message}
                logger.info('Sending the below emails:\n'
                            'To: {0}\n'
                            'Subject: {1}\n'
                            'Body: {2}'.format(unique_email_ids, email_subject, email_message))
                task_instance.info('Sending the below emails:\tTo: {0}\tSubject: {1}\tBody: {2}'.format(
                    unique_email_ids, email_subject, email_message))
                account_utilities.send_email_over_mailjet_service(unique_email_ids, **email_content)

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=60 * 60, time_limit=60 * 60)
def load_data_from_daily_check_app_api(*args):
    logger.info('Loading the DailyCheckApp data to DB.')
    source_utilities.sync_dailycheckapp_realtime_data()
    logger.info('Loaded the DailyCheckApp data to DB successfully.')


@app.task(soft_time_limit=4 * 60 * 60, time_limit=4 * 60 * 60)
def load_data_from_qos_apis(*args):
    logger.info('Loading the QoS data to DB.')
    changes_for_countries = {}

    source_utilities.load_qos_data_source_response_to_model(changes_for_countries)

    countries_ids = list(Country.objects.all().filter(
        iso3_format__in=list(changes_for_countries.keys())
    ).values_list('id', flat=True).order_by('id').distinct('id'))

    for country_id in countries_ids:
        source_utilities.sync_qos_realtime_data(country_id)
    logger.info('Loaded the QoS data to DB successfully.')


@app.task(soft_time_limit=2 * 60 * 60, time_limit=2 * 60 * 60)
def cleanup_school_master_rows():
    task_key = 'cleanup_school_master_rows_status_{current_time}'.format(
        current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'))
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key, 'Cleanup school master rows')

    if task_instance:
        logger.debug('Not found running job for school master cleanup task: {}'.format(task_key))
        country_ids = list(sources_models.SchoolMasterData.objects.values_list('country_id', flat=True).distinct())
        for country_id in country_ids:
            if not country_id:
                continue
            with connection.cursor() as cursor:
                cursor.execute("""
                    DELETE FROM data_sources_schoolmasterdata
                    WHERE country_id = %s AND id IN (
                        SELECT id FROM (
                            SELECT id, ROW_NUMBER() OVER (
                                PARTITION BY school_id_giga
                                ORDER BY created DESC
                            ) as rn
                            FROM data_sources_schoolmasterdata
                            WHERE country_id = %s AND status IN ('DRAFT', 'UPDATED_IN_DRAFT', 'DRAFT_LOCKED', 'UPDATED_IN_DRAFT_LOCKED', 'DELETED', 'DELETED_PUBLISHED', 'DISCARDED')
                        ) t
                        WHERE t.rn > 1
                    )
                """, [country_id, country_id])

                cursor.execute("""
                    DELETE FROM data_sources_schoolmasterdata
                    WHERE country_id = %s AND id IN (
                        SELECT id FROM (
                            SELECT id, ROW_NUMBER() OVER (
                                PARTITION BY school_id_giga
                                ORDER BY published_at DESC
                            ) as rn
                            FROM data_sources_schoolmasterdata
                            WHERE country_id = %s AND status = 'PUBLISHED'
                        ) t
                        WHERE t.rn > 1
                    )
                """, [country_id, country_id])

                cursor.execute("""
                    DELETE FROM data_sources_schoolmasterdata
                    WHERE country_id = %s AND id IN (
                        SELECT id FROM (
                            SELECT id, ROW_NUMBER() OVER (
                                PARTITION BY school_id_giga
                                ORDER BY created DESC
                            ) as rn
                            FROM data_sources_schoolmasterdata
                            WHERE country_id = %s AND is_read = True AND status != 'PUBLISHED'
                        ) t
                        WHERE t.rn > 1
                    )
                """, [country_id, country_id])
        task_instance.info('Deleted duplicate rows for same School GIGA ID chunked by country')
        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=2 * 60 * 60, time_limit=2 * 60 * 60)
def cleanup_health_entity_master_rows():
    task_key = 'cleanup_health_entity_master_rows_status_{current_time}'.format(
        current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'))
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key, 'Cleanup health master rows')

    if task_instance:
        logger.debug('Not found running job for health master cleanup task: {}'.format(task_key))
        country_ids = list(sources_models.HealthEntityMasterIntermediateData.objects.values_list('country_id', flat=True).distinct())
        for country_id in country_ids:
            if not country_id:
                continue
            with connection.cursor() as cursor:
                cursor.execute("""
                    DELETE FROM data_sources_healthentitymasterintermediatedata
                    WHERE country_id = %s AND id IN (
                        SELECT id FROM (
                            SELECT id, ROW_NUMBER() OVER (
                                PARTITION BY health_id_giga
                                ORDER BY created DESC
                            ) as rn
                            FROM data_sources_healthentitymasterintermediatedata
                            WHERE country_id = %s AND status IN ('DRAFT', 'UPDATED_IN_DRAFT', 'DRAFT_LOCKED', 'UPDATED_IN_DRAFT_LOCKED', 'DELETED', 'DELETED_PUBLISHED', 'DISCARDED')
                        ) t
                        WHERE t.rn > 1
                    )
                """, [country_id, country_id])

                # Not published_at: handle_published_entity_master_data_row leaves it NULL and Postgres
                # sorts NULL first on DESC, so the stale row was kept and every update was deleted.
                cursor.execute("""
                    DELETE FROM data_sources_healthentitymasterintermediatedata
                    WHERE country_id = %s AND id IN (
                        SELECT id FROM (
                            SELECT id, ROW_NUMBER() OVER (
                                PARTITION BY health_id_giga
                                ORDER BY created DESC, id DESC
                            ) as rn
                            FROM data_sources_healthentitymasterintermediatedata
                            WHERE country_id = %s AND status = 'PUBLISHED'
                        ) t
                        WHERE t.rn > 1
                    )
                """, [country_id, country_id])

                cursor.execute("""
                    DELETE FROM data_sources_healthentitymasterintermediatedata
                    WHERE country_id = %s AND id IN (
                        SELECT id FROM (
                            SELECT id, ROW_NUMBER() OVER (
                                PARTITION BY health_id_giga
                                ORDER BY created DESC
                            ) as rn
                            FROM data_sources_healthentitymasterintermediatedata
                            WHERE country_id = %s AND is_read = True AND status != 'PUBLISHED'
                        ) t
                        WHERE t.rn > 1
                    )
                """, [country_id, country_id])
        task_instance.info('Deleted duplicate rows for same Health GIGA ID chunked by country')
        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=6 * 60 * 60, time_limit=6 * 60 * 60)
def update_static_data(*args, country_iso3_format=None):
    """
    Background task to Get Static data to Proco DB

    1. School Master Data source

    Execution Frequency: Once in a week/once in 2 weeks
    """
    task_key = 'update_static_data_status_{current_time}'.format(
        current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'))
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(
        task_id, task_key, 'Sync Static Data from School Master sources', check_previous=True)

    if task_instance:
        logger.debug('Not found running job for static data pull handler: {}'.format(task_key))
        load_data_from_school_master_apis(country_iso3_format=country_iso3_format)
        task_instance.info('Completed the load data from School Master API call')
        cleanup_school_master_rows.delay()
        task_instance.info('Scheduled cleanup school master rows')
        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=60 * 60, time_limit=60 * 60)
def finalize_previous_day_data(_prev_result, country_id, date, *args):
    country = Country.objects.get(id=country_id)

    aggregate_real_time_data_to_school_daily_status(country, date)
    aggregate_school_daily_to_country_daily(country, date)

    weekly_data_available = aggregate_school_daily_status_to_school_weekly_status(country, date)
    if weekly_data_available:
        update_country_weekly_status(country, date)

    country.invalidate_country_related_cache()

@app.task(soft_time_limit=60 * 60, time_limit=60 * 60)
def finalize_previous_day_entity_data(_prev_result, country_id, date, entity_type_code, *args):
    from proco.connection_statistics.utils import aggregate_entity_daily_status_to_entity_weekly_status
    from proco.utils.tasks import update_entity_records

    country = Country.objects.get(id=country_id)

    aggregate_entity_daily_status_to_entity_weekly_status(country, date, entity_type_code)

    # Update entity records after aggregation
    update_entity_records()

    country.invalidate_country_related_cache()


@app.task(soft_time_limit=2 * 60 * 60, time_limit=2 * 60 * 60)
def update_live_data(*args, today=True):
    """
    Background task executed multiple times a day to get the real time data to Proco DB

    1. Daily Check App + MLab
    2. QoS

    Execution Frequency: 4-5 times a day
    """
    task_key = 'update_live_data_status_{current_time}_{today}'.format(
        current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'),
        today=today,
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key, 'Sync Realtime Data from Live sources')

    if task_instance:
        logger.debug('Not found running job: {}'.format(task_key))
        countries_ids = Country.objects.values_list('id', flat=True)

        if today:
            today_date = core_utilities.get_current_datetime_object().date()
            chain(
                load_data_from_daily_check_app_api.s(),
                load_data_from_qos_apis.s(),
                chord(
                    group([
                        finalize_previous_day_data.s(country_id, today_date)
                        for country_id in countries_ids
                    ]),
                    finalize_task.si(),
                ),
            ).delay()

        else:
            yesterday_date = core_utilities.get_current_datetime_object().date() - timedelta(days=1)
            chain(
                load_data_from_daily_check_app_api.s(),
                load_data_from_qos_apis.s(),
                chord(
                    group([
                        finalize_previous_day_data.s(country_id, yesterday_date)
                        for country_id in countries_ids
                    ]),
                    finalize_task.si(),
                ),

            ).delay()

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=2 * 60 * 60, time_limit=2 * 60 * 60)
def update_qos_data(*args, today=True):
    """
    Background task executed multiple once a day to get the QoS data to Giga DB
    """
    task_key = 'update_qos_data_status_{current_time}_{today}'.format(
        current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'),
        today=today,
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key,
                                                            'Sync QoS Realtime Data from Live source')

    if task_instance:
        logger.debug('Not found running job: {}'.format(task_key))
        countries_ids = list(QoSData.objects.all().order_by('country_id').values_list(
            'country_id', flat=True).distinct('country_id'))

        if today:
            aggr_date = core_utilities.get_current_datetime_object().date()
        else:
            aggr_date = core_utilities.get_current_datetime_object().date() - timedelta(days=1)

        chain(
            load_data_from_qos_apis.s(),
            chord(
                group([
                    finalize_previous_day_data.s(country_id, aggr_date)
                    for country_id in countries_ids
                ]),
                finalize_task.si(),
            ),

        ).delay()

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=4 * 60, time_limit=5 * 60)
def check_qos_data_freshness():
    """
    check_qos_data_freshness
        Background task executed once a day to report, as an error per country, the QoS data that stopped
        updating: no new upstream version pulled or no QoS day aggregated in time.
        The error messages stay the same while a country is stale, so Sentry keeps one issue per episode.
    """
    current_datetime = core_utilities.get_current_datetime_object()
    task_key = 'check_qos_data_freshness_status_{current_time}'.format(
        current_time=format_date(current_datetime, frmt='%d%m%Y_%H'),
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key, 'Check QoS data freshness per country')

    if task_instance:
        logger.debug('Not found running job for QoS data freshness check: %s', task_key)
        freshness = source_utilities.get_qos_data_freshness(current_datetime)

        stale_countries = [country_freshness for country_freshness in freshness if country_freshness['is_stale']]
        for country_freshness in stale_countries:
            message = 'QoS data is stale for {0}: last new upstream version pulled at {1} UTC, ' \
                      'last aggregated QoS day {2}.'.format(
                          country_freshness['iso3_format'],
                          format_date(country_freshness['last_pulled_at'], frmt='%Y-%m-%d %H:%M'),
                          format_date(country_freshness['last_aggregated_date'], frmt='%Y-%m-%d', default='none'),
                      )
            logger.error(message)
            task_instance.info(message)

        if not stale_countries:
            message = 'QoS data is fresh for all {0} monitored countries'.format(len(freshness))
            logger.info(message)
            task_instance.info(message)

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "%s" name so skipping current iteration', task_key)


def reaggregate_country_late_live_data(country_id, date_school_ids, task_instance):
    """
    reaggregate_country_late_live_data
        Method to re-aggregate the late live data of one country: the school daily rows of the given schools and
        days, the country daily rows of those days, then the school and country weekly rows of their weeks, and
        last the cache of the country.

    :param country_id: Country id
    :param date_school_ids: dict of date to the ids of the schools with late live data on that date
    :param task_instance: BackgroundTask instance to log the progress
    :return: None
    """
    country = Country.objects.get(id=country_id)

    week_school_ids = defaultdict(set)
    for date, school_ids in sorted(date_school_ids.items()):
        aggregate_real_time_data_to_school_daily_status(country, date, school_ids=list(school_ids))
        aggregate_school_daily_to_country_daily(country, date)

        monday_date = date - timedelta(days=date.weekday())
        week_school_ids[monday_date].update(school_ids)

        message = 'Re-aggregated {0} on {1} for {2} schools'.format(
            country.iso3_format, format_date(date, frmt='%Y-%m-%d'), len(school_ids))
        logger.info(message)
        task_instance.info(message)

    for monday_date, school_ids in sorted(week_school_ids.items()):
        weekly_data_available = aggregate_school_daily_status_to_school_weekly_status(
            country, monday_date, school_ids=list(school_ids))
        if weekly_data_available:
            update_country_weekly_status(country, monday_date)

    country.invalidate_country_related_cache()


@app.task(soft_time_limit=55 * 60, time_limit=60 * 60)
def reaggregate_late_live_data(*args, lookback_hours=None):
    """
    reaggregate_late_live_data
        Background task executed once a day to re-aggregate the days that received live measurements after
        they were already aggregated (late Giga Meter uploads, QoS backfills after a stalled share).
        Only the schools with late measurements are re-aggregated, daily and weekly, then the country
        daily and weekly rows of those days and weeks, and the cache of those countries is invalidated.

    :param lookback_hours: Hours of pulled measurements to check, late_live_data_lookback_hours by default
    """
    current_datetime = core_utilities.get_current_datetime_object()
    task_key = 'reaggregate_late_live_data_status_{current_time}'.format(
        current_time=format_date(current_datetime, frmt='%d%m%Y_%H'),
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(
        task_id, task_key, 'Re-aggregate days that received late live data')

    if task_instance:
        logger.debug('Not found running job for late live data re-aggregation: %s', task_key)
        school_dates = source_utilities.get_late_live_data_school_dates(current_datetime, lookback_hours)

        country_dates = defaultdict(dict)
        for (country_id, date), school_ids in school_dates.items():
            country_dates[country_id][date] = school_ids

        failed_countries = 0
        for country_id in sorted(country_dates.keys()):
            try:
                reaggregate_country_late_live_data(country_id, country_dates[country_id], task_instance)
            except SoftTimeLimitExceeded:
                raise
            except Exception as ex:  # noqa: B902 - one broken country must not stop the others
                failed_countries += 1
                message = 'Failed to re-aggregate late live data of country id {0}: {1}'.format(country_id, ex)
                logger.exception(message)
                task_instance.info(message)

        message = 'Re-aggregated {0} country days in {1} countries, {2} failed'.format(
            len(school_dates), len(country_dates) - failed_countries, failed_countries)
        logger.info(message)
        task_instance.info(message)

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "%s" name so skipping current iteration', task_key)


@app.task(soft_time_limit=1 * 60 * 60, time_limit=1 * 60 * 60)
def clean_old_live_data():
    current_datetime = core_utilities.get_current_datetime_object()
    task_key = 'clean_old_live_data_status_{current_time}'.format(
        current_time=format_date(current_datetime, frmt='%d%m%Y_%H'),
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key, 'Clean live data older than 30 days')

    if task_instance:
        logger.debug('Not found running job for live data cleanup handler: {}'.format(task_key))
        older_then_date = current_datetime - timedelta(days=30)

        logger.debug('Deleting all the rows from "RealTimeConnectivity" Data Table which is older than: {0}'.format(
            older_then_date))
        statistics_models.RealTimeConnectivity.objects.filter(created__lt=older_then_date).delete()
        task_instance.info('"RealTimeConnectivity" data table completed')

        logger.debug(
            'Deleting all the rows from "DailyCheckAppMeasurementData" Data Table which is older than: {0}'.format(
                older_then_date))
        # Delete all entries from DailyCheckApp Data Table which is older than 30 days
        sources_models.DailyCheckAppMeasurementData.objects.filter(created_at__lt=older_then_date).delete()
        task_instance.info('"DailyCheckAppMeasurementData" data table completed')

        logger.debug('Deleting all the rows from "QoSData" Data Table which is older than: {0}'.format(older_then_date))
        qos_latest_ids = list(sources_models.QoSData.objects.filter(
            version__isnull=False
        ).order_by('country_id', '-version').distinct('country_id').values_list('id', flat=True))
        # Delete all entries from QoS Data Table but keep latest version per country, and the rows pulled in the
        # last hours: reaggregate_late_live_data reads them to find the days that received late QoS data
        qos_pulled_after = current_datetime - timedelta(hours=sources_config.late_live_data_qos_keep_hours)
        sources_models.QoSData.objects.exclude(id__in=qos_latest_ids).exclude(
            pulled_at__gt=qos_pulled_after,
        ).delete()
        task_instance.info('"QoSData" data table completed')

        logger.debug('Deleting all the rows from "EntityRealTimeConnectivity" Data Table')
        # We need to find the ID of the max version per country
        entity_qos_latest_qs = statistics_models.EntityRealTimeConnectivity.objects.filter(
            version__isnull=False
        ).values('entity__country_id').annotate(
            max_v=Max('version')
        ).order_by().values_list('entity__country_id', 'max_v')

        entity_qos_latest_ids = []
        for country_id, max_version in entity_qos_latest_qs:
            # Get ALL IDs per country that match its max version
            match_ids = list(statistics_models.EntityRealTimeConnectivity.objects.filter(
                entity__country_id=country_id, version=max_version
            ).values_list('id', flat=True))
            if match_ids:
                entity_qos_latest_ids.extend(match_ids)

        # Delete old entries for QoS (keep latest version per country)
        statistics_models.EntityRealTimeConnectivity.objects.filter(
            live_data_source=statistics_configs.QOS_SOURCE
        ).exclude(id__in=entity_qos_latest_ids).delete()

        task_instance.info('"EntityRealTimeConnectivity" data table completed')

        logger.debug('Deleting all the rows from "BackgroundTask" Data Table which is older than: '
                     '{0}'.format(older_then_date))
        # Delete all entries from BackgroundTask Table which are older than 30 days
        # We use ._raw_delete to bypass loading objects into memory for faster execution
        background_tasks_qs = BackgroundTask.objects.filter(created_at__lt=older_then_date)
        background_tasks_qs._raw_delete(background_tasks_qs.db)
        task_instance.info('"BackgroundTask" data table completed')

        # Purge soft-deleted schools and related statuses to reclaim DB space and prevent bloat
        task_instance.info('Purging soft-deleted schools and statuses...')
        deleted_school_ids = list(School.objects.all_records().filter(deleted__isnull=False).values_list('id', flat=True)[:50000])
        task_instance.info('Found {0} soft-deleted schools to purge.'.format(len(deleted_school_ids)))
        for i in range(0, len(deleted_school_ids), 5000):
            chunk = deleted_school_ids[i:i+5000]
            School.objects.all_records().filter(id__in=chunk).update(last_weekly_status=None)
            sources_models.SchoolMasterData.objects.filter(school_id__in=chunk).update(school_id=None)
            statistics_models.SchoolDailyStatus.objects.all_records().filter(school_id__in=chunk)._raw_delete(connection.alias)
            statistics_models.SchoolWeeklyStatus.objects.all_records().filter(school_id__in=chunk)._raw_delete(connection.alias)
            statistics_models.RealTimeConnectivity.objects.all_records().filter(school_id__in=chunk)._raw_delete(connection.alias)
            statistics_models.SchoolRealTimeRegistration.objects.all_records().filter(school_id__in=chunk)._raw_delete(connection.alias)
            sources_models.QoSData.objects.filter(school_id__in=chunk)._raw_delete(connection.alias)
            School.objects.all_records().filter(id__in=chunk)._raw_delete(connection.alias)
        task_instance.info('Purged soft-deleted schools successfully.')

        # Purge any orphan soft-deleted school statuses
        statistics_models.SchoolDailyStatus.objects.all_records().filter(deleted__isnull=False)._raw_delete(connection.alias)
        School.objects.all_records().filter(
            last_weekly_status__in=statistics_models.SchoolWeeklyStatus.objects.all_records().filter(deleted__isnull=False)
        ).update(last_weekly_status=None)
        statistics_models.SchoolWeeklyStatus.objects.all_records().filter(deleted__isnull=False)._raw_delete(connection.alias)

        # Purge soft-deleted entities and related statuses
        task_instance.info('Purging soft-deleted entities and statuses...')
        deleted_entity_ids = list(Entity.objects.all_records().filter(deleted__isnull=False).values_list('id', flat=True)[:50000])
        task_instance.info('Found {0} soft-deleted entities to purge.'.format(len(deleted_entity_ids)))
        for i in range(0, len(deleted_entity_ids), 5000):
            chunk = deleted_entity_ids[i:i+5000]
            Entity.objects.all_records().filter(id__in=chunk).update(last_weekly_status=None)
            sources_models.HealthEntityMasterIntermediateData.objects.filter(entity_id__in=chunk).update(entity_id=None)
            statistics_models.EntityDailyStatus.objects.all_records().filter(entity_id__in=chunk)._raw_delete(connection.alias)
            statistics_models.EntityWeeklyStatus.objects.all_records().filter(entity_id__in=chunk)._raw_delete(connection.alias)
            statistics_models.EntityRealTimeConnectivity.objects.all_records().filter(entity_id__in=chunk)._raw_delete(connection.alias)
            statistics_models.EntityRealTimeRegistration.objects.all_records().filter(entity_id__in=chunk)._raw_delete(connection.alias)

            from proco.entities.models import HealthEntity
            HealthEntity.objects.all_records().filter(entity_id__in=chunk)._raw_delete(connection.alias)
            Entity.objects.all_records().filter(id__in=chunk)._raw_delete(connection.alias)
        task_instance.info('Purged soft-deleted entities successfully.')

        # Purge any orphan soft-deleted entity statuses
        statistics_models.EntityDailyStatus.objects.all_records().filter(deleted__isnull=False)._raw_delete(connection.alias)
        Entity.objects.all_records().filter(
            last_weekly_status__in=statistics_models.EntityWeeklyStatus.objects.all_records().filter(deleted__isnull=False)
        ).update(last_weekly_status=None)
        statistics_models.EntityWeeklyStatus.objects.all_records().filter(deleted__isnull=False)._raw_delete(connection.alias)

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=10 * 60 * 60, time_limit=10 * 60 * 60)
def data_loss_recovery_for_pcdc_weekly_task(start_week_no, end_week_no, year, pull_data, *args):
    """
    data_loss_recovery_for_pcdc_weekly_task
        Task to schedule manually from Console.
    """
    if not start_week_no or not end_week_no or not year:
        logger.error('Required args not provided: [start_week_no, end_week_no, year]')
        return

    logger.info('Starting data loss recovery for pcdc task: start_week_no "{0}" - end_week_no "{1}" - '
                'year "{2}"'.format(start_week_no, end_week_no, year))

    task_key = 'data_loss_recovery_for_pcdc_weekly_task_start_week_no_{0}_end_week_no_{1}_year_{2}_on_{3}'.format(
        start_week_no, end_week_no, year, format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'))

    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(
        task_id, task_key, 'Recover the data for PCDC live source')

    if task_instance:
        logger.debug('Not found running job: {}'.format(task_key))
        cmd_args = [
            '-start_week_no={}'.format(start_week_no),
            '-end_week_no={}'.format(end_week_no),
            '-year={}'.format(year),
        ]

        if pull_data:
            cmd_args.append('--pull_data')

        call_command('data_loss_recovery_for_pcdc_weekly', *cmd_args)

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=1 * 60 * 60, time_limit=1 * 60 * 60)
def clean_historic_data():
    current_datetime = core_utilities.get_current_datetime_object()
    task_key = 'clean_historic_data_status_{current_time}'.format(
        current_time=format_date(current_datetime, frmt='%d%m%Y_%H%M%S'),
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key, 'Clean historic data')

    if task_instance:
        logger.debug('Not found running job for historic data cleanup handler: {}'.format(task_key))
        cmd_args = [
            '--clean_school_master_historical_rows',
        ]

        call_command('data_source_additional_steps', *cmd_args)
        task_instance.info('Completed school master historical record cleanup.')

        cmd_args = [
            '--clean_health_entity_master_historical_rows',
        ]

        call_command('data_source_additional_steps', *cmd_args)
        task_instance.info('Completed health entity master historical record cleanup.')

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=2 * 60 * 60, time_limit=2 * 60 * 60)
def scheduler_for_data_loss_recovery_for_qos_dates(
    country_iso3_format,
    start_date,
    end_date,
    check_missing_dates,
    pull_data,
    aggregate_data
):
    current_datetime = core_utilities.get_current_datetime_object()
    task_key = 'scheduler_for_data_loss_recovery_for_qos_dates_{current_time}'.format(
        current_time=format_date(current_datetime, frmt='%d%m%Y_%H%M%S'),
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key, 'Data loss recovery for QoS dates')

    if task_instance:
        logger.debug('Not found running job for qos data loss utility handler: {}'.format(task_key))
        cmd_args = []
        if country_iso3_format:
            cmd_args.append('-country_code={}'.format(country_iso3_format))

        if start_date:
            cmd_args.append('-start_date={}'.format(start_date))
        if end_date:
            cmd_args.append('-end_date={}'.format(end_date))

        if check_missing_dates is True:
            cmd_args.append('--check_missing_dates')
        if pull_data is True:
            cmd_args.append('--pull_data')
        if aggregate_data is True:
            cmd_args.append('--aggregate')

        call_command('data_loss_recovery_for_qos_dates', *cmd_args)
        task_instance.info('Completed QoS data loss recovery utility handler.')

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=4 * 60 * 60, time_limit=4 * 60 * 60)
def scheduler_for_data_loss_recovery_for_school_master_version(
    country_iso3_format,
    pull_data,
    pull_version,
):
    current_datetime = core_utilities.get_current_datetime_object()
    task_key = 'scheduler_for_data_loss_recovery_for_school_master_version_{code}_{current_time}'.format(
        current_time=format_date(current_datetime, frmt='%d%m%Y_%H'),
        code=country_iso3_format,
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key,
                                                            'Data loss recovery for School Master versions')

    if task_instance:
        logger.debug('Not found running job for school master data loss utility handler: {0}'.format(task_key))
        cmd_args = []
        if country_iso3_format:
            cmd_args.append('-country_code={0}'.format(country_iso3_format))

        if pull_data is True:
            cmd_args.append('--pull_data')

        if pull_version:
            cmd_args.append('-pull_version={0}'.format(pull_version))

        call_command('data_loss_recovery_for_school_master_version', *cmd_args)
        task_instance.info('Completed School Master data loss recovery utility handler.')

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


def validate_config(config: dict, parent: str, *children: str):
    if not config:
        raise ImproperlyConfigured(
            "DATA_SOURCE_CONFIG is missing from settings."
        )
    if parent not in config:
        raise ImproperlyConfigured(
            f"Missing required config section: DATA_SOURCE_CONFIG['{parent}']"
        )
    parent_config = config[parent]
    missing = [key for key in children if key not in parent_config]
    if missing:
        raise ImproperlyConfigured(
            f"Missing required config keys in DATA_SOURCE_CONFIG['{parent}']: "
            f"{', '.join(missing)}"
        )
    return parent_config


def validate_schema_and_sync_schema_table_data(profile_file, schema_name, share_name, country_iso3_format,
                                               country_codes_for_inclusion, country_codes_for_exclusion, errors):
    # Create a SharingClient.
    try:
        client = source_utilities.ProcoSharingClient(profile_file)
        health_master_share = client.get_share(share_name)
    except HTTPError as ex:
        logger.warning('Failed to get Health Master share [HTTP {0}]: {1}'.format(
            getattr(ex.response, 'status_code', 'error'), ex))
        health_master_share = None
    except Exception as ex:
        logger.warning('Failed to get Health Master share: {0}'.format(ex))
        health_master_share = None

    changes_for_countries = {}
    deleted_entities = []
    if health_master_share:
        health_master_schema = client.get_schema(health_master_share, schema_name)
        if health_master_schema:
            schema_tables = client.list_tables(health_master_schema)
            logger.debug('All tables ready to access: {0}'.format(schema_tables))

            health_master_fields = [f.name for f in
                                    sources_models.HealthEntityMasterIntermediateData._meta.get_fields()]
            for schema_table in schema_tables:
                schema_country_code = schema_table.name.strip().upper()
                logger.debug('#' * 10)
                logger.debug('Table: %s', schema_table)
                if country_iso3_format and country_iso3_format.strip().upper() != schema_country_code:
                    continue
                if len(country_codes_for_inclusion) > 0 and schema_country_code not in country_codes_for_inclusion:
                    logger.warning('Country with ISO3 Format ({0}) is not configured in Health Master country '
                                   'inclusion list. Hence skipping the load for this country code.'.format(
                                       schema_table.name))
                    continue
                if len(country_codes_for_exclusion) > 0 and schema_country_code in country_codes_for_exclusion:
                    logger.warning('Country with ISO3 Format ({0}) configured to exclude from Health Master data pull. '
                                   'Hence skipping the load for this country code.'.format(schema_table.name))
                    continue
                try:
                    source_utilities.vaildate_master_version_and_sync_health_master_data(
                        profile_file, share_name, schema_name, schema_table.name, changes_for_countries,
                        deleted_entities, health_master_fields)
                except (HTTPError, DataError, ValueError) as ex:
                    logger.warning('Exception caught for "{0}": {1}'.format(schema_table.name, str(ex)))
                except Exception as ex:
                    logger.warning('Exception caught for "{0}": {1}'.format(schema_table.name, str(ex)))
            return changes_for_countries, deleted_entities, errors
        else:
            logger.warning('Health Master schema ({0}) does not exist to use for share ({1}).'.format(schema_name,
                                                                                                     share_name))
    else:
        logger.warning('Health Master share ({0}) does not exist to use.'.format(share_name))

    return changes_for_countries, deleted_entities, errors


def load_entity_data_from_health_master_apis(country_iso3_format=None):
    """
    Background task which handles Health Master Data source changes from APIs to PROCO DB
    Execution Frequency: Once in a week
    """
    logger.info('Starting loading the health master data from API to DB.')

    errors = []
    ds_settings = validate_config(settings.DATA_SOURCE_CONFIG,
                                  "HEALTH_MASTER", "SHARE_NAME", "SCHEMA_NAME", "DASHBOARD_URL",
                                  "COUNTRY_INCLUSION_LIST", "COUNTRY_EXCLUSION_LIST",
                                  "SHARE_CREDENTIALS_VERSION", "ENDPOINT", "BEARER_TOKEN", "EXPIRATION_TIME"
                                  )
    share_name = ds_settings['SHARE_NAME']
    schema_name = ds_settings['SCHEMA_NAME']
    dashboard_url = ds_settings['DASHBOARD_URL']
    country_codes_for_inclusion = [
        country_code.strip().upper()
        for country_code in ds_settings['COUNTRY_INCLUSION_LIST']
        if country_code.strip()
    ]
    country_codes_for_exclusion = [
        country_code.strip().upper()
        for country_code in ds_settings['COUNTRY_EXCLUSION_LIST']
        if country_code.strip()
    ]

    if len(country_codes_for_inclusion) == 0:
        logger.warning(
            'HEALTH_MASTER_COUNTRY_INCLUSION_LIST is not configured. '
            'Skipping Health Master data pull.'
        )
        return

    profile_json = {
        'shareCredentialsVersion': ds_settings.get('SHARE_CREDENTIALS_VERSION', 1),
        'endpoint': ds_settings.get('ENDPOINT'),
        'bearerToken': ds_settings.get('BEARER_TOKEN'),
        'expirationTime': ds_settings.get('EXPIRATION_TIME')
    }
    profile_file = os.path.join(
        settings.BASE_DIR,
        'health_master_profile_{dt}.share'.format(
            dt=format_date(core_utilities.get_current_datetime_object())
        )
    )
    open(profile_file, 'w').write(json.dumps(profile_json))

    changes_for_countries, deleted_entities, errors = validate_schema_and_sync_schema_table_data(profile_file,
                                                                                                 schema_name,
                                                                                                 share_name,
                                                                                                 country_iso3_format,
                                                                                                 country_codes_for_inclusion,
                                                                                                 country_codes_for_exclusion,
                                                                                                 errors)

    try:
        os.remove(profile_file)
    except OSError:
        pass

    has_data_changes = len(list(filter(lambda val: val, list(changes_for_countries.values())))) > 0

    if has_data_changes or len(errors) > 0 or len(deleted_entities) > 0:
        # 2. For Change Detection:
        # a) When a change is detected in the external data source (Health master data source),
        # then system should trigger an email notification to the designated editor and publisher.
        # b) The email notification should include information about name of the changed data source and
        # a link to the interface in which reviewer can view the updated data.

        editors_and_publishers = get_user_emails_for_permissions([
            auth_models.RolePermission.CAN_UPDATE_SCHOOL_MASTER_DATA,
            auth_models.RolePermission.CAN_PUBLISH_SCHOOL_MASTER_DATA,
        ])

        if len(editors_and_publishers) > 0:
            email_subject = sources_config.health_master_update_email_subject_format % (
                core_utilities.get_project_title()
            )

            email_message = sources_config.health_master_update_email_message_format
            delete_msg = ''

            if len(deleted_entities) > 0:
                if len(deleted_entities) > 5:
                    delete_msg = """
                    Deleted Entities count: {0}
                    """.format(len(deleted_entities))
                else:
                    delete_msg = """
                    Deleted entities details from health master data source:
                        {0}
                    """.format('\n'.join(deleted_entities))

            error_msg = ''
            if len(errors) > 0:
                error_msg = """
                Few records failed due to the following errors in the Health Master Data Source. We kindly request you to correct these errors so that the skipped records will be available for preview and publish next time:
                {}
                """.format('\n'.join(['{0}) {1}'.format(index, errors[index]) for index in range(len(errors))]))
            email_message = email_message.format(
                delete_msg=delete_msg,
                dashboard_url='Dashboard url: {}'.format(dashboard_url) if dashboard_url else '',
                error_msg=error_msg,
            )

            email_content = {'subject': email_subject, 'message': email_message}
            account_utilities.send_email_over_mailjet_service(editors_and_publishers, **email_content)


@app.task(soft_time_limit=SOFT_TIME_LIMIT, time_limit=TIME_LIMIT)
def update_entity_static_data(*args, country_iso3_format=None):
    """
    Background task to Get Static data to Proco DB
    1. Health Master Data source
    Execution Frequency: Once in a week/once in 2 weeks
    """
    task_key = 'update_entity_static_data{current_time}'.format(
        current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'))

    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(
        task_id, task_key, 'Sync Static Data from Health Master sources', check_previous=True)
    if task_instance:
        logger.debug('Not found running job for static data pull handler: {}'.format(task_key))
        load_entity_data_from_health_master_apis(country_iso3_format=country_iso3_format)
        task_instance.info('Completed the load data from Health Master API call')
        cleanup_health_entity_master_rows.delay()
        task_instance.info('Scheduled cleanup health master rows')
        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=3 * 55 * 60, time_limit=3 * 55 * 60)
def handle_published_entity_master_data_row(published_row=None, country_ids=None):
    """
    Background task to handle all the published rows of school master data source

    Execution Frequency: Every 12 hours
    """
    logger.info('Handling the published health master data rows.')

    entity_type = EntityType.objects.filter(code='health').first()
    if not entity_type:
        logger.warning('Health EntityType does not exist. Skipping handle_published_entity_master_data_row.')
        return

    master_model = apps.get_model(*entity_type.master_data_model.split('.'))
    detail_model = (
        apps.get_model(*entity_type.detail_model.split('.'))
        if entity_type.detail_model else None
    )

    if country_ids and len(country_ids) > 0:
        task_key = 'handle_published_entity_master_data_row_status_{current_time}_country_ids_{ids}'.format(
            current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'),
            ids='_'.join([str(c_id) for c_id in country_ids]),
        )
        task_description = 'Handle published entity master data rows for countries'
    elif published_row:
        task_key = 'handle_published_entity_master_data_row_status_{current_time}_row_id_{ids}'.format(
            current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'),
            ids=published_row.id,
        )
        task_description = 'Handle published entity master data row for single record'
    else:
        task_key = 'handle_published_entity_master_data_row_status_{current_time}'.format(
            current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'))
        task_description = 'Handle published entity master data rows'

    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(
        task_id, task_key, task_description)

    if task_instance:
        logger.debug('Not found running job for published rows handler task: {}'.format(task_key))
        updated_entity_ids = []
        created_entity_ids = []

        # Manually updating the records as PUBLISHED
        master_model.objects.filter(
            is_read=False
        ).update(
            status=master_model.ROW_STATUS_PUBLISHED
        )

        new_published_records = master_model.objects.filter(
            status=master_model.ROW_STATUS_PUBLISHED,
            is_read=False,
        )

        if published_row:
            new_published_records = new_published_records.filter(pk=published_row.id)

        if country_ids and len(country_ids) > 0:
            new_published_records = new_published_records.filter(country_id__in=country_ids)

        new_published_record_ids = list(new_published_records.values_list('id', flat=True))
        task_instance.info('Total published records to update: {}'.format(len(new_published_record_ids)))

        entity_field_names = {f.name for f in Entity._meta.fields}
        entity_field_map = {f.name: f for f in Entity._meta.fields}
        lookup_fields = {
            'giga_id', 'country', 'entity_type',
            'country_id', 'entity_type_id', 'id',
            'admin1', 'admin2', 'admin1_id', 'admin2_id',
            'geopoint', 'external_id', 'name'
        }
        if detail_model:
            detail_entity_field_names = {f.name for f in detail_model._meta.fields}
            detail_entity_field_map = {f.name: f for f in detail_model._meta.fields}
            detail_lookup_fields = {'entity', 'entity_id', 'id', 'deleted'}

        for i in range(0, len(new_published_record_ids), 2000):
            chunk_ids = new_published_record_ids[i:i+2000]
            data_chunk = list(master_model.objects.filter(id__in=chunk_ids))
            if not data_chunk:
                continue

            # Pre-fetch Admin1 and Admin2 metadata to prevent N+1 queries
            admin1_giga_ids = [row.admin1_id_giga for row in data_chunk if not core_utilities.is_blank_string(row.admin1_id_giga)]
            admin2_giga_ids = [row.admin2_id_giga for row in data_chunk if not core_utilities.is_blank_string(row.admin2_id_giga)]
            chunk_country_ids = list(set([row.country_id for row in data_chunk]))

            admin1_map = {}
            if admin1_giga_ids:
                admin1_qs = CountryAdminMetadata.objects.filter(
                    country_id__in=chunk_country_ids,
                    giga_id_admin__in=admin1_giga_ids,
                    layer_name=CountryAdminMetadata.LAYER_NAME_ADMIN1,
                )
                admin1_map = {(a.country_id, a.giga_id_admin): a for a in admin1_qs}

            admin2_map = {}
            if admin2_giga_ids:
                admin2_qs = CountryAdminMetadata.objects.filter(
                    country_id__in=chunk_country_ids,
                    giga_id_admin__in=admin2_giga_ids,
                    layer_name=CountryAdminMetadata.LAYER_NAME_ADMIN2,
                )
                admin2_map = {(a.country_id, a.giga_id_admin): a for a in admin2_qs}

            # Batch fetch existing Entity records to avoid N+1 SELECT queries
            health_giga_ids = [row.health_id_giga for row in data_chunk]
            existing_entities = {
                e.giga_id: e for e in Entity.objects.filter(
                    giga_id__in=health_giga_ids,
                    entity_type=entity_type,
                    deleted__isnull=True
                )
            }

            local_entities = {}
            entities_to_create = []
            entities_to_update = []

            # Find latest row per unique health_id_giga within the chunk
            latest_row_by_giga = {}
            for row in data_chunk:
                latest_row_by_giga[row.health_id_giga] = row

            row_field_names = {f.name for f in data_chunk[0]._meta.fields}
            common_entity_fields = (entity_field_names & row_field_names) - lookup_fields

            for giga_id, row in latest_row_by_giga.items():
                try:
                    admin1_instance = None
                    if not core_utilities.is_blank_string(row.admin1_id_giga):
                        admin1_instance = admin1_map.get((row.country_id, row.admin1_id_giga))

                    admin2_instance = None
                    if not core_utilities.is_blank_string(row.admin2_id_giga):
                        admin2_instance = admin2_map.get((row.country_id, row.admin2_id_giga))

                    entity_defaults = {
                        name: getattr(row, name)
                        for name in common_entity_fields
                    }
                    entity_defaults['geopoint'] = Point(row.longitude, row.latitude)
                    entity_defaults['admin1'] = admin1_instance
                    entity_defaults['admin2'] = admin2_instance
                    entity_defaults['external_id'] = row.facility_id_govt
                    entity_defaults['name'] = row.facility_name
                    entity_defaults['connectivity_type'] = (
                        'unknown' if core_utilities.is_blank_string(row.connectivity_type) else row.connectivity_type
                    )
                    entity_defaults['coverage_type'] = normalize_coverage_type(getattr(row, 'coverage_type', None))
                    entity_defaults['coverage_status'] = get_coverage_status_from_type(entity_defaults['coverage_type'])
                    entity_defaults = normalize_defaults_for_model_fields(entity_defaults, entity_field_map)

                    # Map connectivity fields to connectivity_status for Entity

                    connectivity_ever_connected = str(
                        getattr(row, 'connectivity_ever_connected', '') or ''
                    ).lower().strip()
                    download_speed_govt = getattr(row, 'download_speed_govt', None)
                    connectivity_govt = str(
                        getattr(row, 'connectivity_govt', '') or ''
                    ).lower().strip()
                    connectivity = str(
                        getattr(row, 'connectivity', '') or ''
                    ).lower().strip()

                    if connectivity_ever_connected in ['yes', 'true']:
                        entity_defaults['connectivity_status'] = 'good'
                    elif download_speed_govt is not None and download_speed_govt > 0:
                        entity_defaults['connectivity_status'] = 'good'
                    elif connectivity_govt in ['yes', 'true', 'good', 'moderate'] or connectivity in [
                        'yes', 'true', 'good', 'moderate',
                    ]:
                        entity_defaults['connectivity_status'] = 'good'
                    elif (
                        connectivity_ever_connected in ['no', 'false']
                        or connectivity_govt in ['no', 'false']
                        or connectivity in ['no', 'false']
                    ):
                        entity_defaults['connectivity_status'] = 'no'
                    else:
                        entity_defaults['connectivity_status'] = 'unknown'


                    if giga_id in existing_entities:
                        entity = existing_entities[giga_id]
                        for k, v in entity_defaults.items():
                            setattr(entity, k, v)
                        entity.name_lower = str(entity.name).lower()
                        if entity.external_id:
                            entity.external_id = str(entity.external_id).lower()
                        entities_to_update.append(entity)
                    else:
                        entity = Entity(
                            giga_id=giga_id,
                            country_id=row.country_id,
                            entity_type=entity_type,
                        )
                        for k, v in entity_defaults.items():
                            setattr(entity, k, v)
                        entity.name_lower = str(entity.name).lower()
                        if entity.external_id:
                            entity.external_id = str(entity.external_id).lower()
                        entities_to_create.append(entity)

                    local_entities[giga_id] = entity
                except Exception as ex:
                    logger.debug('Error building Entity record: {0}'.format(ex))
                    task_instance.info('Error building Entity record for ID ({0}) on publishing: {1}'.format(row.id, ex))

            # Perform Entity bulk creation
            if entities_to_create:
                Entity.objects.bulk_create(entities_to_create)
                # Populate IDs back into local_entities map
                for entity in entities_to_create:
                    local_entities[entity.giga_id] = entity

            # Perform Entity bulk update
            if entities_to_update:
                entity_fields_to_update = [
                    'geopoint', 'admin1', 'admin2', 'external_id', 'name', 'name_lower',
                    'connectivity_status', 'coverage_status',
                ]
                # Also include dynamic fields
                dummy_row = data_chunk[0]
                for f in dummy_row._meta.fields:
                    if f.name in entity_field_names and f.name not in lookup_fields:
                        entity_fields_to_update.append(f.name)
                entity_fields_to_update = list(set(entity_fields_to_update))
                Entity.objects.bulk_update(entities_to_update, fields=entity_fields_to_update)

            # Process detail models (e.g. HealthEntity) in bulk
            if detail_model:
                existing_details = {
                    d.entity_id: d for d in detail_model.objects.filter(
                        entity_id__in=[e.id for e in local_entities.values() if e.id],
                        deleted__isnull=True
                    )
                }

                details_to_create = []
                details_to_update = []
                common_detail_fields = (detail_entity_field_names & row_field_names) - detail_lookup_fields

                for giga_id, row in latest_row_by_giga.items():
                    entity = local_entities.get(giga_id)
                    if not entity or not entity.id:
                        continue

                    try:
                        detail_entity_defaults = {
                            name: getattr(row, name)
                            for name in common_detail_fields
                        }
                        detail_entity_defaults = normalize_defaults_for_model_fields(
                            detail_entity_defaults,
                            detail_entity_field_map,
                        )

                        if entity.id in existing_details:
                            detail = existing_details[entity.id]
                            for k, v in detail_entity_defaults.items():
                                setattr(detail, k, v)
                            details_to_update.append(detail)
                        else:
                            detail = detail_model(entity=entity)
                            for k, v in detail_entity_defaults.items():
                                setattr(detail, k, v)
                            details_to_create.append(detail)
                    except Exception as ex:
                        logger.debug('Error building detail model record: {0}'.format(ex))
                        task_instance.info('Error building detail record for ID ({0}) on publishing: {1}'.format(row.id, ex))

                if details_to_create:
                    detail_model.objects.bulk_create(details_to_create)

                if details_to_update:
                    detail_fields_to_update = [
                        f.name for f in detail_model._meta.fields
                        if f.name not in detail_lookup_fields
                    ]
                    detail_model.objects.bulk_update(details_to_update, fields=detail_fields_to_update)

            # Link master rows to their updated Entity
            rows_to_update = []
            for row in data_chunk:
                entity = local_entities.get(row.health_id_giga)
                if entity and entity.id:
                    row.is_read = True
                    row.entity = entity
                    rows_to_update.append(row)

            if rows_to_update:
                master_model.objects.bulk_update(rows_to_update, fields=['is_read', 'entity'])


        # Need to update the below tasks once ready
        # if len(updated_entity_ids) > 0:
        #     for i in range(0, len(updated_entity_ids), 20):
        #         populate_school_new_fields_task.delay(None, None, None, school_ids=updated_entity_ids[i:i + 20])
        #
        #
        # for new_entity_id in created_entity_ids:
        #     # As it's a new entity added through Entity Master record publishing, add the school to search index
        #     cmd_args = ['--update_index', '-entity_id={0}'.format(new_entity_id)]
        #     call_command('index_rebuild_schools', *cmd_args)

        background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "{0}" name so skipping current iteration'.format(task_key))


@app.task(soft_time_limit=2 * 60 * 60, time_limit=2 * 60 * 60)
def send_school_master_data_change_slack_notification(country_iso3_format):
    """
    Background task to calculate delta changes and send Slack notification for school master data updates.
    """
    current_datetime = core_utilities.get_current_datetime_object()
    task_key = 'send_school_master_data_change_slack_notification_{country}_{current_time}'.format(
        country=country_iso3_format,
        current_time=format_date(current_datetime, frmt='%d%m%Y_%H%M%S'),
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(task_id, task_key,
                                                            'Send School Master Data Changes Slack Notification')

    if task_instance:
        try:
            logger.info(f'Calculating delta changes for {country_iso3_format}.')

            country = Country.objects.filter(iso3_format=country_iso3_format).first()
            if not country:
                logger.warning(f'Country with ISO3 Format ({country_iso3_format}) not found in DB.')
                return None

            # Get New SchoolMasterData rows
            pulled_at_date = core_utilities.get_current_datetime_object().date()
            school_master_data = sources_models.SchoolMasterData.objects.filter(
                country=country,
                pulled_at__gt=pulled_at_date
            ).select_related('school')

            # Calculate delta changes from SchoolMasterData table
            change_summary = calculate_school_master_delta_changes(school_master_data, country)

            if change_summary:
                # Send Slack notification
                slack_service = SlackNotificationService()
                slack_service.send_school_master_update_notification(change_summary, publish_source='pre_review')

                task_instance.info(f'Slack notification sent for {change_summary["country"]} - '
                                   f'New: {change_summary["new_rows_count"]}, '
                                   f'Updated: {change_summary["updated_rows_count"]}, '
                                   f'Deleted: {change_summary["deleted_rows_count"]}')
            else:
                task_instance.info(f'No changes found for {country_iso3_format}')

            background_task_utilities.task_on_complete(task_instance)

        except Exception as e:
            logger.error(f'Error in school master data change notification task: {str(e)}')
            task_instance.error(f'Failed to send notification: {str(e)}')
            background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info(f'Found running Job with "{task_key}" name so skipping current iteration')


def send_slack_notifications(change_summary, publish_source='auto_publish'):
    """Send Slack notifications for published school master data changes."""
    for country_iso3, summary in change_summary.items():
        if not summary['new_schools'] and not summary['updated_schools'] and not summary['deleted_schools']:
            continue
        country = Country.objects.filter(iso3_format=country_iso3).first()
        summary = format_changes_for_slack(country, summary)
        slack_service = SlackNotificationService()
        slack_service.send_school_master_update_notification(summary, publish_source=publish_source)


def send_slack_notifications_after_soft_time_limit(change_summary, publish_source):
    """
    send_slack_notifications_after_soft_time_limit
        Method to send the Slack notifications of a task stopped by its soft time limit, without letting a
        Slack error replace SoftTimeLimitExceeded as the reason the task stopped
    :param change_summary: Dictionary of the changes per country, as built by the School Master tasks
    :param publish_source: Source of publishing
    :return: None
    """
    try:
        send_slack_notifications(change_summary, publish_source=publish_source)
    except Exception as ex:
        logger.error('Slack notification failed after soft time limit: {0}'.format(ex))


def is_school_master_row_saved_as_read(row):
    """
    is_school_master_row_saved_as_read
        Method to check in the DB whether a School Master row is already stored as read, e.g. when a time
        limit interrupted the task while row.save() was returning
    :param row: SchoolMasterData instance
    :return: True if the row is stored with is_read=True, False if it is not or the check itself fails
    """
    try:
        return sources_models.SchoolMasterData.objects.filter(pk=row.pk, is_read=True).exists()
    except Exception as ex:
        # Called while handling SoftTimeLimitExceeded: never let this check replace it
        logger.error('Could not check if School Master row {0} was saved: {1}'.format(row.pk, ex))
        return False


def queue_populate_school_new_fields(school_ids):
    """
    queue_populate_school_new_fields
        Method to schedule populate_school_new_fields_task for the given schools, in batches of 20
    :param school_ids: List of School IDs
    :return: None
    """
    for i in range(0, len(school_ids), 20):
        populate_school_new_fields_task.delay(None, None, None, school_ids=school_ids[i:i + 20])


def add_published_row_to_change_summary(country_summary, is_new_school, is_deleted_row, school_changes):
    """
    add_published_row_to_change_summary
        Method to count a saved School Master published row in its country's Slack change summary
    :param country_summary: change_summary entry of the row's country
    :param is_new_school: True if the row had no school before being published
    :param is_deleted_row: True if the row has the DELETED status
    :param school_changes: Changes per model type and field, as returned by compare_target_model_changes
    :return: None
    """
    if is_new_school:
        country_summary['new_schools'] += 1

    if is_deleted_row:
        country_summary['deleted_schools'] += 1

    if any(school_changes.values()):
        country_summary['updated_schools'] += 1
        # Increase column count
        for model_type, field_changes in school_changes.items():
            model_changes = country_summary['{0}_changes'.format(model_type)]
            for field, count in field_changes.items():
                model_changes.setdefault(field, 0)
                model_changes[field] += count


# ############################# Entity Live Data Tasks #############################

class EntityAggregationOngoingException(Exception):
    """Raised when the Giga Meter entity API reports aggregation is still in progress."""
    pass


ENTITY_GIGA_METER_MAX_RETRIES = 3


def fetch_entity_giga_meter_ping_data(entity_type_code, country_iso3, logger, last_measurement_date=None):
    """
    Fetch live measurement data from the entity Giga Meter API for a specific country.
    Iterates through pages and yields all available records.

    When last_measurement_date is provided, the API is called with timestamp filtering
    so that only records newer than the given date are returned. This enables incremental
    fetching — on subsequent runs the task only processes new data instead of re-reading
    every page from scratch.

    Endpoint format:
        {BASE_URL}/api/v1/measurements/v2/sandbox
            ?entity_type={entity_type_code}
            &country_iso3_code={country_iso3}
            &orderBy=-timestamp
            &size={page_size}
            &page={page}
            [&filterBy=timestamp&filterCondition=gt&filterValue={last_measurement_date}]

    Args:
        entity_type_code: The entity type code (e.g. 'health').
        country_iso3: ISO3 country code (e.g. 'KEN').
        logger: Logger instance.
        last_measurement_date: Optional ISO 8601 datetime string (e.g. '2026-06-22T00:00:00Z').
            When provided, only records with timestamp > this value are fetched.

    Yields:
        dict: Record dicts with entity giga_id and connectivity metrics.
    """
    entity_gm_settings = settings.DATA_SOURCE_CONFIG.get('DAILY_CHECK_APP')
    if not entity_gm_settings:
        logger.warning('DAILY_CHECK_APP config not found in DATA_SOURCE_CONFIG. Skipping.')
        return

    base_url = entity_gm_settings.get('BASE_URL')
    if not base_url:
        logger.warning('DAILY_CHECK_APP BASE_URL not configured. Skipping.')
        return

    measurement_path = entity_gm_settings.get('MEASUREMENT_PATH', '/api/v1/measurements/v2/sandbox')
    api_code = entity_gm_settings.get('API_CODE', 'DAILY_CHECK_APP')
    page_size = entity_gm_settings.get('PAGE_SIZE', 50)

    # Build the full endpoint URL
    api_endpoint = '{base_url}{path}'.format(
        base_url=base_url.rstrip('/'),
        path=measurement_path,
    )

    # Build auth headers using reusable utility with entity-specific API code
    request_config = {
        'url': api_endpoint,
        'method': 'GET',
        'auth_token_required': True,
        'headers': {
            'Content-Type': 'application/json',
        },
    }
    headers = source_utilities.get_request_headers(request_config, api_code=api_code)

    page = 0

    while True:
        params = {
            'entity_type': entity_type_code,
            'country_iso3_code': country_iso3,
            'orderBy': '-timestamp',
            'size': page_size,
            'page': page,
        }

        # Apply incremental timestamp filter when a watermark date is available
        if last_measurement_date:
            params['filterBy'] = 'timestamp'
            params['filterCondition'] = 'gt'
            params['filterValue'] = last_measurement_date

        try:
            # Build full URL for logging so parameters are visible
            log_url = f"{api_endpoint}?page={page}&size={page_size}&country={country_iso3}"
            logger.info(
                'Entity Giga Meter - Fetching page %d for country %s from %s',
                page, country_iso3, log_url,
            )
            response = requests.get(api_endpoint, params=params, headers=headers)

            if response.status_code == status.HTTP_404_NOT_FOUND:
                logger.warning(
                    'Entity Giga Meter - No measurement data found for country %s on page %d. '
                    'Skipping country. URL: %s Response: %s',
                    country_iso3, page, response.url, response.text,
                )
                break

            if response.status_code != status.HTTP_200_OK:
                logger.error(
                    'Entity Giga Meter - Failed to fetch data: %s - %s',
                    response.status_code, response.text,
                )
                raise HTTPError('API returned {0}'.format(response.status_code))

            response_data = response.json()

            # The response may be a list (like the school endpoint) or a dict with 'data' key
            if isinstance(response_data, dict):
                meta = response_data.get('meta', {})
                if meta.get('aggregationSchedulerStatus') == 'on_going':
                    logger.info('Entity Giga Meter - API indicated ongoing aggregation. Will retry.')
                    raise EntityAggregationOngoingException('Aggregation is currently on_going.')
                data = response_data.get('data', [])
            else:
                # Response is a flat list of records
                data = response_data

            if not data:
                logger.info('Entity Giga Meter - No more data for country %s.', country_iso3)
                break

            for record in data:
                giga_id = (
                    record.get('giga_id')
                    or record.get('entity_id_giga')
                    or record.get(f'giga_id_{entity_type_code}')
                )
                if not giga_id:
                    logger.error(f"Missing giga_id in record! Keys available: {list(record.keys())}")
                    continue

                # Parse timestamp to date
                timestamp_raw = record.get('timestamp') or record.get('created_at')
                if timestamp_raw:
                    try:
                        record_date = datetime.fromisoformat(
                            timestamp_raw.replace('Z', '+00:00')
                        ).date()
                    except (ValueError, AttributeError):
                        record_date = core_utilities.get_current_datetime_object().date()
                else:
                    record_date = core_utilities.get_current_datetime_object().date()

                yield {
                    'timestamp_date__date': record_date,
                    'giga_id': giga_id,
                    'download_speed': record.get('download'),
                    'upload_speed': record.get('upload'),
                    'avg_latency': record.get('latency'),
                    'country_code': record.get('country_code', country_iso3),
                }

            # If we received fewer records than page_size, there's no more data
            if len(data) < page_size:
                break

            page += 1

        except EntityAggregationOngoingException:
            raise
        except Exception as e:
            logger.error('Entity Giga Meter - Error fetching page %d for country %s: %s', page, country_iso3, e)
            raise


def fetch_entity_map(giga_ids, entity_type_code='health', country=None):
    """
    Fetch Entity objects for the given list of giga_ids.

    Args:
        giga_ids: List of entity giga IDs.
        entity_type_code: Entity type code to filter by.
        country: Optional Country; giga_id is only unique per entity type and country.

    Returns:
        Dict mapping giga_id -> Entity instance.
    """
    entity_map = {}
    if not giga_ids:
        return entity_map

    entity_qs = Entity.objects.filter(entity_type__code=entity_type_code, deleted__isnull=True)
    if country is not None:
        entity_qs = entity_qs.filter(country=country)

    chunk_size = 5000
    for i in range(0, len(giga_ids), chunk_size):
        chunk_ids = giga_ids[i:i + chunk_size]
        for entity in (
            entity_qs
                .filter(giga_id__in=chunk_ids)
                .only('id', 'giga_id')
                .iterator(chunk_size=1000)
        ):
            entity_map[entity.giga_id] = entity

    return entity_map


def aggregate_entity_ping_rows(rows, entity_map):
    """
    Aggregate raw entity measurement API rows by (entity_id, date).

    Groups records by entity and date, computing averages for download speed,
    upload speed, and latency. This mirrors aggregate_ping_rows() in
    giga_meter/tasks.py but adapted for entity measurement data.

    Args:
        rows: List of row dicts from the API.
        entity_map: Dict mapping giga_id -> Entity.

    Returns:
        List of aggregated result dicts.
    """
    aggregated = {}
    for row in rows:
        entity = entity_map.get(row.get('giga_id'))
        if entity is None:
            continue

        key = (entity.id, row['timestamp_date__date'])

        download = float(row.get('download_speed')) if row.get('download_speed') is not None else None
        upload = float(row.get('upload_speed')) if row.get('upload_speed') is not None else None
        latency = float(row.get('avg_latency')) if row.get('avg_latency') is not None else None

        if key not in aggregated:
            aggregated[key] = {
                'entity': entity,
                'date': row['timestamp_date__date'],
                'downloads': [download] if download is not None else [],
                'uploads': [upload] if upload is not None else [],
                'latencies': [latency] if latency is not None else [],
            }
        else:
            if download is not None:
                aggregated[key]['downloads'].append(download)
            if upload is not None:
                aggregated[key]['uploads'].append(upload)
            if latency is not None:
                aggregated[key]['latencies'].append(latency)

    results = []
    for data in aggregated.values():
        downloads = data['downloads']
        avg_download = sum(downloads) / len(downloads) if downloads else None

        uploads = data['uploads']
        avg_upload = sum(uploads) / len(uploads) if uploads else None

        latencies = data['latencies']
        avg_latency = sum(latencies) / len(latencies) if latencies else None

        results.append({
            'entity': data['entity'],
            'date': data['date'],
            'connectivity_speed': int(avg_download) if avg_download is not None else None,
            'connectivity_upload_speed': int(avg_upload) if avg_upload is not None else None,
            'connectivity_latency': avg_latency,
        })

    return results


def bulk_upsert_entity_daily_status(batch):
    """
    Bulk upsert EntityDailyStatus records.

    Mirrors bulk_upsert_school_status() in giga_meter/tasks.py but for entities.

    Args:
        batch: List of EntityDailyStatus instances.
    """
    if not batch:
        return

    deduplicated_batch = {}
    for item in batch:
        key = (item.entity_id, item.date, item.live_data_source)
        deduplicated_batch[key] = item

    unique_batch = list(deduplicated_batch.values())

    existing_qs = statistics_models.EntityDailyStatus.objects.filter(
        entity_id__in=[s.entity_id for s in unique_batch],
        date__in=list(set(s.date for s in unique_batch)),
        live_data_source__in=list(set(s.live_data_source for s in unique_batch)),
    )

    existing_records = {}
    for record in existing_qs:
        key = (record.entity_id, record.date, record.live_data_source)
        existing_records[key] = record

    to_create = []
    to_update = []

    # is_connected_* come from the ping records (bulk_upsert_entity_ping_status), as for schools.
    update_fields = ['connectivity_speed', 'connectivity_upload_speed', 'connectivity_latency']

    for item in unique_batch:
        key = (item.entity_id, item.date, item.live_data_source)
        if key in existing_records:
            existing = existing_records[key]
            existing.connectivity_speed = item.connectivity_speed
            existing.connectivity_upload_speed = item.connectivity_upload_speed
            existing.connectivity_latency = item.connectivity_latency
            to_update.append(existing)
        else:
            to_create.append(item)

    try:
        with transaction.atomic():
            if to_update:
                statistics_models.EntityDailyStatus.objects.bulk_update(
                    to_update,
                    fields=update_fields,
                )
            if to_create:
                statistics_models.EntityDailyStatus.objects.bulk_create(to_create)
    except (DataError, Exception) as e:
        logger.warning('Entity Giga Meter - Bulk operation failed (%s), falling back to iterative update_or_create.', e)
        for item in unique_batch:
            statistics_models.EntityDailyStatus.objects.update_or_create(
                entity_id=item.entity_id,
                date=item.date,
                live_data_source=item.live_data_source,
                defaults={
                    'connectivity_speed': item.connectivity_speed,
                    'connectivity_upload_speed': item.connectivity_upload_speed,
                    'connectivity_latency': item.connectivity_latency,
                }
            )


def run_entity_ping_aggregation(entity_type_code, task_instance, logger, full_sync=False):
    """
    Run entity ping aggregation: fetch measurements per-country from the Giga Meter API,
    aggregate by (entity, date), and upsert into EntityDailyStatus.

    The API requires a country_iso3_code parameter, so we iterate over all countries
    that have entities of the given type.

    Args:
        entity_type_code: Entity type code (e.g. 'health').
        task_instance: Background task instance for logging.
        logger: Logger instance.
        full_sync: If True, skip incremental filtering and fetch all available data
            from the API. Used by the management command for backfilling.
    """
    logger.info('Entity Giga Meter - Aggregating measurement data for %s', entity_type_code)
    task_instance.info('Entity Giga Meter - Aggregating {0} data'.format(entity_type_code))

    # Get all countries that have entities of this type
    country_iso3_list = list(
        Country.objects.filter(
            entities__entity_type__code=entity_type_code,
            entities__deleted__isnull=True,
        ).distinct().values_list('iso3_format', flat=True)
    )

    if not country_iso3_list:
        logger.info('Entity Giga Meter - No countries found with %s entities.', entity_type_code)
        task_instance.info('Entity Giga Meter - No countries found with {0} entities.'.format(entity_type_code))
        return

    logger.info('Entity Giga Meter - Processing %d countries: %s', len(country_iso3_list), country_iso3_list)
    task_instance.info('Entity Giga Meter - Processing {0} countries'.format(len(country_iso3_list)))

    total_upserted = 0
    current_datetime = core_utilities.get_current_datetime_object()
    current_date = current_datetime.date()

    for country_iso3 in country_iso3_list:
        try:
            # Compute the last known measurement date for this country to enable
            # incremental fetching — only records newer than this date will be
            # returned by the API.  On the very first run (no existing data),
            # last_measurement_date is None and no filter is applied.
            # When full_sync=True (management command backfill), always fetch everything.
            last_measurement_date = None
            cache_key = f'entity_gm_watermark_{entity_type_code}_{country_iso3}'

            if not full_sync:
                cached_date_str = cache.get(cache_key)
                db_date_str = None

                try:
                    country_obj_for_watermark = Country.objects.filter(iso3_format=country_iso3).first()
                    if country_obj_for_watermark:
                        # Only rows with measurements: the ping task writes the same rows (without speeds)
                        # and must not move this watermark forward.
                        last_daily_date = statistics_models.EntityDailyStatus.objects.filter(
                            Q(connectivity_speed__isnull=False) | Q(connectivity_upload_speed__isnull=False),
                            entity__country=country_obj_for_watermark,
                            entity__entity_type__code=entity_type_code,
                            live_data_source=statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE,
                        ).order_by('-date').values_list('date', flat=True).first()

                        if last_daily_date:
                            db_date_str = last_daily_date.strftime('%Y-%m-%dT00:00:00Z')
                except Exception as e:
                    logger.warning(f"Error checking DB watermark for country {country_iso3}: {e}")

                if db_date_str and cached_date_str:
                    last_measurement_date = max(db_date_str, cached_date_str)
                else:
                    last_measurement_date = db_date_str or cached_date_str

                if last_measurement_date:
                    logger.info(
                        'Entity Giga Meter - Country %s: incremental fetch from %s (db=%s, cache=%s)',
                        country_iso3, last_measurement_date, db_date_str, cached_date_str
                    )
                else:
                    logger.info(
                        'Entity Giga Meter - Country %s: no existing data, fetching all records',
                        country_iso3,
                    )
            else:
                logger.info(
                    'Entity Giga Meter - Country %s: full_sync mode, fetching all records',
                    country_iso3,
                )

            raw_rows = list(fetch_entity_giga_meter_ping_data(
                entity_type_code, country_iso3, logger,
                last_measurement_date=last_measurement_date,
            ))

            if not raw_rows:
                logger.info('Entity Giga Meter - No records for country %s.', country_iso3)
                continue

            # Update cache watermark so we don't fetch these records again next time
            max_fetched_date = max(r['timestamp_date__date'] for r in raw_rows)
            cache.set(cache_key, max_fetched_date.strftime('%Y-%m-%dT00:00:00Z'), timeout=None)

            # Build entity map from the fetched giga_ids
            giga_ids = list(set(r.get('giga_id') for r in raw_rows if r.get('giga_id')))
            entity_map = fetch_entity_map(giga_ids, entity_type_code)

            logger.info(
                'Entity Giga Meter - Country %s: fetched %d rows, mapped %d entities',
                country_iso3, len(raw_rows), len(entity_map),
            )

            # Aggregate
            aggregated_records = aggregate_entity_ping_rows(raw_rows, entity_map)

            # Convert to EntityDailyStatus instances
            batch = []
            unique_dates = set()
            for data in aggregated_records:
                batch.append(statistics_models.EntityDailyStatus(
                    entity=data['entity'],
                    date=data['date'],
                    live_data_source=statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE,
                    connectivity_speed=data['connectivity_speed'],
                    connectivity_upload_speed=data['connectivity_upload_speed'],
                    connectivity_latency=data['connectivity_latency'],
                ))
                unique_dates.add(data['date'])

            # Upsert
            bulk_upsert_entity_daily_status(batch)
            total_upserted += len(batch)

            logger.info('Entity Giga Meter - Country %s: upserted %d records across %d dates', country_iso3, len(batch), len(unique_dates))

            # Auto-aggregate to WeeklyStatus
            country_obj = Country.objects.filter(iso3_format=country_iso3).first()
            if country_obj:
                from proco.connection_statistics.utils import aggregate_entity_daily_status_to_entity_weekly_status
                for aggregate_date in unique_dates:
                    aggregate_entity_daily_status_to_entity_weekly_status(country_obj, aggregate_date, entity_type_code)

            # Auto-register entities for realtime data (only entities with valid speed measurements)
            valid_entities = {
                data['entity'] for data in aggregated_records
                if data.get('connectivity_speed') is not None
            }

            existing_regs = {
                reg.entity_id: reg
                for reg in statistics_models.EntityRealTimeRegistration.objects.all_records().filter(
                    entity__in=valid_entities
                )
            }

            to_create = []
            to_update = []
            if unique_dates:
                min_ping_date = min(unique_dates)
            else:
                min_ping_date = current_date

            for entity_obj in valid_entities:
                reg = existing_regs.get(entity_obj.id)
                if reg:
                    updated = False
                    if not reg.rt_registered:
                        reg.rt_registered = True
                        updated = True
                    if reg.rt_source != statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE:
                        reg.rt_source = statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE
                        updated = True
                    if not reg.rt_registration_date or reg.rt_registration_date.date() > min_ping_date:
                        if reg.rt_registration_date and timezone.is_aware(reg.rt_registration_date):
                            start_datetime = timezone.make_aware(datetime.combine(min_ping_date, datetime.min.time()))
                        else:
                            start_datetime = datetime.combine(min_ping_date, datetime.min.time())
                        reg.rt_registration_date = start_datetime
                        updated = True

                    if updated:
                        to_update.append(reg)
                else:
                    if settings.USE_TZ:
                        start_datetime = timezone.make_aware(datetime.combine(min_ping_date, datetime.min.time()))
                    else:
                        start_datetime = datetime.combine(min_ping_date, datetime.min.time())

                    to_create.append(statistics_models.EntityRealTimeRegistration(
                        entity=entity_obj,
                        rt_registered=True,
                        rt_source=statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE,
                        rt_registration_date=start_datetime
                    ))

            if to_create:
                statistics_models.EntityRealTimeRegistration.objects.bulk_create(to_create, batch_size=5000)
            if to_update:
                statistics_models.EntityRealTimeRegistration.objects.bulk_update(
                    to_update,
                    ['rt_registered', 'rt_source', 'rt_registration_date'],
                    batch_size=5000
                )

        except EntityAggregationOngoingException:
            # Re-raise to let the task retry
            raise
        except Exception as ex:
            logger.error('Entity Giga Meter - Error processing country %s: %s', country_iso3, ex)
            task_instance.info('Entity Giga Meter - Error for country {0}: {1}'.format(country_iso3, ex))

    logger.info('Entity Giga Meter - Total upserted: %d EntityDailyStatus records', total_upserted)
    task_instance.info('Entity Giga Meter - Total upserted: {0} records'.format(total_upserted))

    try:
        from proco.utils.tasks import update_entity_records
        logger.info('Entity Giga Meter - Triggering update_entity_records() to safely update last_weekly_status')
        update_entity_records()
    except Exception as ex:
        logger.error('Entity Giga Meter - Error executing update_entity_records: %s', ex)
        task_instance.info('Entity Giga Meter - Error executing update_entity_records: {0}'.format(ex))


@app.task(
    soft_time_limit=4 * 60 * 60,
    time_limit=4 * 60 * 60,
)
def update_entity_live_data_from_giga_meter(
    entity_type_code='health',
    force_tasks=False,
    retry_attempt=0,
):
    """
    Celery task: Fetch aggregated ping data for entities from the Giga Meter API and store it.

    This is the entity equivalent of fetch_and_aggregate_ping_data in giga_meter/tasks.py.
    It is entity-type generic — pass any entity_type_code (default: 'health').

    Args:
        entity_type_code: The entity type code (e.g. 'health', 'library'). Default: 'health'.
        force_tasks: If True, generates a unique task key to bypass deduplication.
        retry_attempt: Current retry attempt count (for internal retry logic).

    Execution Frequency: 3 times a day (configured in taskapp/__init__.py)
    """
    if not settings.HEALTH_GIGA_METER_ENABLE_AUTO_SYNC:
        logger.warning(
            'Entity Giga Meter live data sync is disabled. '
            'To enable, update "HEALTH_GIGA_METER_ENABLE_AUTO_SYNC" to True.'
        )
        return

    timestamp = core_utilities.get_current_datetime_object()
    timestamp_str = format_date(
        timestamp,
        frmt='%d%m%Y_%H%M%S' if force_tasks else '%d%m%Y_%H%M',
    )

    task_key = f'update_entity_live_data_giga_meter_{entity_type_code}_{timestamp_str}'
    task_id = current_task.request.id or str(uuid.uuid4())

    task_instance = background_task_utilities.task_on_start(
        task_id,
        task_key,
        f'Entity Giga Meter - Fetch and aggregate {entity_type_code} ping data',
    )

    if not task_instance:
        logger.info(f'Found running job with key "{task_key}", skipping.')
        return

    try:
        logger.info(
            f"Entity Giga Meter - Starting {entity_type_code} ping aggregation "
            f"(attempt {retry_attempt}/{ENTITY_GIGA_METER_MAX_RETRIES})"
        )

        run_entity_ping_aggregation(
            entity_type_code=entity_type_code,
            task_instance=task_instance,
            logger=logger,
        )

        task_instance.info("Entity Giga Meter - Ping aggregation completed successfully.")

    except EntityAggregationOngoingException:
        next_attempt = retry_attempt + 1
        logger.info(
            f"Entity Giga Meter - Aggregation still ongoing. Attempt {next_attempt}/{ENTITY_GIGA_METER_MAX_RETRIES}"
        )
        task_instance.info(
            f"Entity Giga Meter - Aggregation ongoing. Scheduling retry {next_attempt}/{ENTITY_GIGA_METER_MAX_RETRIES}"
        )
        if next_attempt > ENTITY_GIGA_METER_MAX_RETRIES:
            logger.error("Entity Giga Meter - Maximum retry attempts reached. Stopping.")
            task_instance.info("Entity Giga Meter - Maximum retries reached. Task will not be rescheduled.")
            return

        update_entity_live_data_from_giga_meter.apply_async(
            kwargs={
                'entity_type_code': entity_type_code,
                'force_tasks': force_tasks,
                'retry_attempt': next_attempt
            },
            countdown=60 * 5
        )
    except Exception as e:
        logger.error(f"Entity Giga Meter - Error during ping aggregation for {entity_type_code}: {e}")
        task_instance.info(f"Entity Giga Meter - Error: {e}")
        raise

    finally:
        background_task_utilities.task_on_complete(task_instance)


ENTITY_PING_RECORDS_PAGE_SIZE = 1000
ENTITY_PING_RECORDS_TIMEOUT_SECONDS = 120


def fetch_entity_ping_records(entity_type_code, country_iso3, start_date, end_date, logger):
    """
    fetch_entity_ping_records
        Fetch the daily ping summaries of one country's entities from the Giga Meter API.
        Entity equivalent of fetch_aggregated_ping_data_from_api in giga_meter/tasks.py.
        Each record is the summary of one device of one entity for one day.

        Endpoint: {BASE_URL}/ping-aggregation/entity-records
            ?entity_type={entity_type_code}&country_iso3_code={country_iso3}
            &from={start_date}&to={end_date}&page={page}&pageSize={page_size}

    :param entity_type_code: Entity type code (e.g. 'health')
    :param country_iso3: ISO3 country code (e.g. 'KEN')
    :param start_date: First day to fetch (inclusive)
    :param end_date: Last day to fetch (inclusive)
    :param logger: Logger instance
    :return: Iterator of row dicts
    """
    base_url = settings.DATA_SOURCE_CONFIG.get('DAILY_CHECK_APP', {}).get('BASE_URL')
    if not base_url:
        logger.warning('Entity Giga Meter pings - DAILY_CHECK_APP BASE_URL not configured. Skipping.')
        return

    api_endpoint = '{0}/ping-aggregation/entity-records'.format(base_url.rstrip('/'))
    api_code = settings.DATA_SOURCE_CONFIG['DAILY_CHECK_APP'].get('API_CODE', 'DAILY_CHECK_APP')

    request_config = {
        'url': api_endpoint,
        'method': 'GET',
        'auth_token_required': True,
    }
    headers = source_utilities.get_request_headers(request_config, api_code=api_code)

    page = 1
    while True:
        params = {
            'entity_type': entity_type_code,
            'country_iso3_code': country_iso3,
            'from': start_date.strftime('%Y-%m-%d'),
            'to': end_date.strftime('%Y-%m-%d'),
            'page': page,
            'pageSize': ENTITY_PING_RECORDS_PAGE_SIZE,
        }
        logger.info('Entity Giga Meter pings - Fetching page %s for country %s', page, country_iso3)
        response = requests.get(
            api_endpoint, params=params, headers=headers, timeout=ENTITY_PING_RECORDS_TIMEOUT_SECONDS)

        # Meter answers 400 for a country it does not know (no iso3_format in its country table)
        if response.status_code == status.HTTP_400_BAD_REQUEST and 'Unknown country_iso3_code' in response.text:
            logger.warning('Entity Giga Meter pings - Country %s unknown to Giga Meter. Skipping.', country_iso3)
            return

        if response.status_code != status.HTTP_200_OK:
            logger.error(
                'Entity Giga Meter pings - Failed to fetch data: %s - %s', response.status_code, response.text)
            raise HTTPError('API returned {0}'.format(response.status_code))

        json_response = response.json()
        meta = json_response.get('meta', {})

        if meta.get('aggregationSchedulerStatus') == 'on_going':
            logger.info('Entity Giga Meter pings - API indicated ongoing aggregation. Will retry.')
            raise EntityAggregationOngoingException('Aggregation is currently on_going.')

        data = json_response.get('data', [])
        if not data:
            break

        for record in data:
            record_datetime = parse_datetime(record.get('timestamp_date') or '')
            if not record.get('giga_id') or record_datetime is None:
                logger.warning('Entity Giga Meter pings - Skipping record without giga_id or date: %s', record)
                continue

            yield {
                'timestamp_date__date': record_datetime.date(),
                'giga_id': record['giga_id'],
                'avg_uptime': record.get('uptime'),
                'avg_latency': record.get('unloaded_latency_avg'),
                'is_connected_true': record.get('is_connected_true'),
                'is_connected_all': record.get('is_connected_all'),
            }

        if (page * ENTITY_PING_RECORDS_PAGE_SIZE) >= meta.get('total', 0):
            break

        page += 1


def aggregate_entity_ping_records(rows, entity_map):
    """
    aggregate_entity_ping_records
        Group the device rows by (entity, date) and average them across devices.
        Same rule as aggregate_ping_rows in giga_meter/tasks.py for schools.

    :param rows: Row dicts from fetch_entity_ping_records
    :param entity_map: Dict mapping giga_id -> Entity
    :return: List of dicts, one per entity and date
    """
    aggregated = {}
    for row in rows:
        entity = entity_map.get(row['giga_id'])
        if entity is None:
            continue

        key = (entity.id, row['timestamp_date__date'])
        if key not in aggregated:
            aggregated[key] = {
                'entity': entity,
                'date': row['timestamp_date__date'],
                'is_connected_true': [],
                'is_connected_all': [],
                'uptimes': [],
                'latencies': [],
            }

        values = aggregated[key]
        values['is_connected_true'].append(float(row.get('is_connected_true') or 0.0))
        values['is_connected_all'].append(float(row.get('is_connected_all') or 0.0))
        if row.get('avg_uptime') is not None:
            values['uptimes'].append(float(row['avg_uptime']))
        if row.get('avg_latency') is not None:
            values['latencies'].append(float(row['avg_latency']))

    def mean(numbers):
        return sum(numbers) / len(numbers) if numbers else None

    return [
        {
            'entity': values['entity'],
            'date': values['date'],
            'is_connected_true': mean(values['is_connected_true']),
            'is_connected_all': mean(values['is_connected_all']),
            'final_uptime': mean(values['uptimes']),
            'final_latency': mean(values['latencies']),
        }
        for values in aggregated.values()
    ]


def bulk_upsert_entity_ping_status(batch):
    """
    bulk_upsert_entity_ping_status
        Create or update the EntityDailyStatus rows with the ping fields only, so the speeds written by
        bulk_upsert_entity_daily_status are kept. Entity equivalent of bulk_upsert_school_status.

    :param batch: List of EntityDailyStatus instances
    :return: None
    """
    if not batch:
        return

    unique_batch = list({(item.entity_id, item.date, item.live_data_source): item for item in batch}.values())

    existing_records = {
        (record.entity_id, record.date, record.live_data_source): record
        for record in statistics_models.EntityDailyStatus.objects.filter(
            entity_id__in=[item.entity_id for item in unique_batch],
            date__in=list({item.date for item in unique_batch}),
            live_data_source__in=list({item.live_data_source for item in unique_batch}),
        )
    }

    update_fields = ['uptime', 'connectivity_latency', 'is_connected_true', 'is_connected_all']
    to_create = []
    to_update = []

    for item in unique_batch:
        existing = existing_records.get((item.entity_id, item.date, item.live_data_source))
        if existing:
            for field in update_fields:
                setattr(existing, field, getattr(item, field))
            to_update.append(existing)
        else:
            to_create.append(item)

    try:
        with transaction.atomic():
            if to_update:
                statistics_models.EntityDailyStatus.objects.bulk_update(to_update, fields=update_fields)
            if to_create:
                statistics_models.EntityDailyStatus.objects.bulk_create(to_create)
    except Exception:  # noqa: B902 - same fallback as bulk_upsert_school_status
        logger.warning(
            'Entity Giga Meter pings - Bulk operation failed, falling back to iterative update_or_create.',
            exc_info=True,
        )
        for item in unique_batch:
            statistics_models.EntityDailyStatus.objects.update_or_create(
                entity_id=item.entity_id,
                date=item.date,
                live_data_source=item.live_data_source,
                defaults={field: getattr(item, field) for field in update_fields},
            )


def run_entity_ping_records_aggregation(entity_type_code, start_date, end_date, task_instance, logger):
    """
    run_entity_ping_records_aggregation
        Fetch the daily ping summaries country by country, average them per entity and day,
        and upsert them into EntityDailyStatus. Entity equivalent of run_ping_aggregation.
        One country's failure does not stop the others, but if every country fails (e.g. Giga Meter down
        or invalid API key) the last error is raised, so the task fails as the school one does.

    :param entity_type_code: Entity type code (e.g. 'health')
    :param start_date: First day to fetch (inclusive)
    :param end_date: Last day to fetch (inclusive)
    :param task_instance: Background task instance for logging
    :param logger: Logger instance
    :return: None
    """
    logger.info('Entity Giga Meter pings - Aggregating %s ping data from %s to %s',
                entity_type_code, start_date, end_date)
    message = 'Entity Giga Meter pings - Aggregating {0} ping data from {1} to {2}'.format(
        entity_type_code, start_date, end_date)
    task_instance.info(message)

    countries = Country.objects.filter(
        entities__entity_type__code=entity_type_code,
        entities__deleted__isnull=True,
    ).distinct().only('id', 'iso3_format')

    total_records = 0
    failed_countries = 0
    last_error = None
    for country in countries:
        try:
            rows = list(fetch_entity_ping_records(
                entity_type_code, country.iso3_format, start_date, end_date, logger))
            if not rows:
                continue

            entity_map = fetch_entity_map(
                list({row['giga_id'] for row in rows}), entity_type_code, country=country)

            batch = [
                statistics_models.EntityDailyStatus(
                    entity=data['entity'],
                    date=data['date'],
                    live_data_source=statistics_configs.DAILY_CHECK_APP_MLAB_SOURCE,
                    is_connected_true=data['is_connected_true'],
                    is_connected_all=data['is_connected_all'],
                    uptime=data['final_uptime'],
                    connectivity_latency=data['final_latency'],
                )
                for data in aggregate_entity_ping_records(rows, entity_map)
            ]
            bulk_upsert_entity_ping_status(batch)
            total_records += len(batch)

            logger.info('Entity Giga Meter pings - Country %s: %s rows fetched, %s records upserted',
                        country.iso3_format, len(rows), len(batch))
        except EntityAggregationOngoingException:
            raise
        except Exception as ex:  # noqa: B902 - one country's failure must not stop the others
            logger.exception('Entity Giga Meter pings - Error processing country %s', country.iso3_format)
            message = 'Entity Giga Meter pings - Error for country {0}: {1}'.format(country.iso3_format, ex)
            task_instance.info(message)
            failed_countries += 1
            last_error = ex

    logger.info('Entity Giga Meter pings - Upserted %s EntityDailyStatus records', total_records)
    message = 'Entity Giga Meter pings - Upserted {0} EntityDailyStatus records'.format(total_records)
    task_instance.info(message)

    if last_error is not None and failed_countries == len(countries):
        raise last_error


@app.task(
    soft_time_limit=4 * 60 * 60,
    time_limit=4 * 60 * 60,
)
def update_entity_ping_data_from_giga_meter(
    entity_type_code='health',
    date_str=None,
    force_tasks=False,
    retry_attempt=0,
):
    """
    update_entity_ping_data_from_giga_meter
        Celery task: fetch the daily ping summaries of the entities from the Giga Meter API for the
        target day and the day before, and store them in EntityDailyStatus.
        Entity equivalent of fetch_and_aggregate_ping_data in giga_meter/tasks.py.

        Execution Frequency: 4 times a day, after each Giga Meter aggregation run (taskapp/__init__.py)

    :param entity_type_code: Entity type code (default: 'health')
    :param date_str: Target day as YYYY-MM-DD (default: today)
    :param force_tasks: If True, use a unique task key to bypass deduplication
    :param retry_attempt: Current retry attempt while Giga Meter aggregation is on_going
    :return: None
    """
    if not settings.HEALTH_GIGA_METER_PING_ENABLE_AUTO_SYNC:
        logger.warning(
            'Entity Giga Meter ping data sync is disabled. '
            'To enable, update "HEALTH_GIGA_METER_PING_ENABLE_AUTO_SYNC" to True.',
        )
        return

    timestamp_str = format_date(
        core_utilities.get_current_datetime_object(),
        frmt='%d%m%Y_%H%M%S' if force_tasks else '%d%m%Y_%H%M',
    )
    task_key = 'update_entity_ping_data_from_giga_meter_{0}_{1}'.format(entity_type_code, timestamp_str)
    task_id = current_task.request.id or str(uuid.uuid4())

    task_instance = background_task_utilities.task_on_start(
        task_id,
        task_key,
        'Entity Giga Meter - Fetch and aggregate {0} ping data'.format(entity_type_code),
    )

    if not task_instance:
        logger.info('Found running job with key "%s", skipping.', task_key)
        return

    if date_str:
        target_date = datetime.strptime(date_str, '%Y-%m-%d').date()
    else:
        target_date = core_utilities.get_current_datetime_object().date()

    try:
        logger.info('Entity Giga Meter pings - Starting %s ping aggregation for %s (attempt %s/%s)',
                    entity_type_code, target_date, retry_attempt, ENTITY_GIGA_METER_MAX_RETRIES)

        run_entity_ping_records_aggregation(
            entity_type_code=entity_type_code,
            start_date=target_date - timedelta(days=1),
            end_date=target_date,
            task_instance=task_instance,
            logger=logger,
        )

        task_instance.info('Entity Giga Meter pings - Ping aggregation completed successfully.')

    except EntityAggregationOngoingException:
        next_attempt = retry_attempt + 1
        message = 'Entity Giga Meter pings - Aggregation ongoing. Scheduling retry {0}/{1}'.format(
            next_attempt, ENTITY_GIGA_METER_MAX_RETRIES)
        task_instance.info(message)
        if next_attempt > ENTITY_GIGA_METER_MAX_RETRIES:
            logger.error('Entity Giga Meter pings - Maximum retry attempts reached. Stopping.')
            task_instance.info('Entity Giga Meter pings - Maximum retries reached. Task will not be rescheduled.')
            return

        update_entity_ping_data_from_giga_meter.apply_async(
            kwargs={
                'entity_type_code': entity_type_code,
                'date_str': target_date.strftime('%Y-%m-%d'),
                'force_tasks': force_tasks,
                'retry_attempt': next_attempt,
            },
            countdown=15 * 60,
        )

    except Exception as ex:  # noqa: B902 - recorded on the background task, then raised again
        logger.exception('Entity Giga Meter pings - Error during %s ping aggregation', entity_type_code)
        message = 'Entity Giga Meter pings - Error: {0}'.format(ex)
        task_instance.info(message)
        raise

    finally:
        background_task_utilities.task_on_complete(task_instance)


@app.task(soft_time_limit=2 * 60 * 60, time_limit=2 * 60 * 60)
def update_entity_qos_data(entity_type_code='health', today=True):
    """
    Celery task: Fetch QoS data for entities from Delta Sharing and aggregate to EntityDailyStatus.

    This is the entity equivalent of update_qos_data in data_sources/tasks.py.
    It is entity-type generic — pass any entity_type_code (default: 'health').

    Args:
        entity_type_code: The entity type code (e.g. 'health', 'library'). Default: 'health'.
        today: If True, aggregate for today. If False, aggregate for yesterday.

    Execution Frequency: Once a day (configured in taskapp/__init__.py)
    """
    if not settings.ENTITY_LIVE_DATA_ENABLE_AUTO_SYNC:
        logger.warning(
            'Entity live data sync is disabled. '
            'To enable, update "ENTITY_LIVE_DATA_ENABLE_AUTO_SYNC" to True.'
        )
        return

    task_key = 'update_entity_qos_data_{type}_{current_time}_{today}'.format(
        type=entity_type_code,
        current_time=format_date(core_utilities.get_current_datetime_object(), frmt='%d%m%Y_%H'),
        today=today,
    )
    task_id = current_task.request.id or str(uuid.uuid4())
    task_instance = background_task_utilities.task_on_start(
        task_id, task_key,
        f'Sync Entity QoS Realtime Data ({entity_type_code})',
    )

    if task_instance:
        logger.debug('Entity QoS - Not found running job: %s', task_key)

        try:
            # Step 1: Load entity QoS data from Delta Sharing
            logger.info('Entity QoS - Loading %s QoS data from Delta Sharing...', entity_type_code)
            task_instance.info(f'Entity QoS - Loading {entity_type_code} QoS data from Delta Sharing...')
            source_utilities.load_entity_qos_data_source_response_to_model(entity_type_code=entity_type_code)
            task_instance.info(f'Entity QoS - Completed loading {entity_type_code} QoS data.')

            # Step 2: Get country IDs that have entity realtime data
            countries_ids = list(
                statistics_models.EntityRealTimeConnectivity.objects.filter(
                    live_data_source=statistics_configs.QOS_SOURCE,
                    entity__entity_type__code=entity_type_code,
                    entity__deleted__isnull=True,
                ).values_list(
                    'entity__country_id', flat=True
                ).distinct().order_by('entity__country_id')
            )

            logger.info('Entity QoS - Found %d countries with %s QoS data.', len(countries_ids), entity_type_code)
            task_instance.info(f'Entity QoS - Found {len(countries_ids)} countries with {entity_type_code} QoS data.')

            # Step 3: Sync realtime data to daily status for each country
            for country_id in countries_ids:
                try:
                    source_utilities.sync_entity_qos_realtime_data(country_id, entity_type_code=entity_type_code)
                except Exception as ex:
                    logger.error(
                        'Entity QoS - Error syncing realtime data for country %s: %s', country_id, str(ex)
                    )
                    task_instance.info(
                        f'Entity QoS - Error for country {country_id}: {ex}'
                    )

            task_instance.info(f'Entity QoS - Completed {entity_type_code} QoS sync.')

        except Exception as exc:
            logger.exception('Entity QoS - Error during QoS data sync')
            task_instance.info(f'Entity QoS - Error occurred: {exc}')
            raise

        finally:
            background_task_utilities.task_on_complete(task_instance)
    else:
        logger.info('Found running Job with "%s" name so skipping current iteration', task_key)
