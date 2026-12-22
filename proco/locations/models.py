import numpy as np
from django.contrib.gis.db.models import MultiPolygonField
from django.core.exceptions import ValidationError
from django.db import models
from django.utils import timezone
from django.utils.translation import ugettext as _
from jsonfield import JSONField
from model_utils import Choices
from model_utils.models import TimeStampedModel
import pytz
from sklearn.cluster import MiniBatchKMeans
from sklearn.metrics import DistanceMetric

from proco.core.models import BaseModelMixin, CustomDateTimeField
from proco.locations.managers import CountryManager
from proco.locations.utils import get_random_name_image
from proco.utils.cache import cache_manager


def validate_timezone_name(value):
    if value not in pytz.all_timezones_set:
        raise ValidationError(_('Unknown timezone: {0}').format(value))


class BBoxMixin(models.Model):
    centroid = JSONField(null=True, blank=True, default=list)
    bbox = JSONField(null=True, blank=True, default=list)

    class Meta:
        abstract = True


class GeometryMixin(models.Model):
    geometry = MultiPolygonField(verbose_name=_('Country border geometry'), null=True, blank=True)

    class Meta:
        abstract = True


class Country(GeometryMixin, TimeStampedModel):
    SCHOOL_DATA_TYPE_GOVERNMENT = 'government'
    SCHOOL_DATA_TYPE_OSM = 'osm'
    SCHOOL_DATA_TYPE_NOT_MAPPED = 'not_mapped'

    SCHOOL_DATA_TYPE_CHOICES = Choices(
        (SCHOOL_DATA_TYPE_GOVERNMENT, _('Government')),
        (SCHOOL_DATA_TYPE_OSM, _('OSM')),
        (SCHOOL_DATA_TYPE_NOT_MAPPED, _('Not mapped')),
    )

    name = models.CharField(max_length=255)
    code = models.CharField(max_length=32)

    iso3_format = models.CharField(max_length=32, null=True, blank=True)

    flag = models.ImageField(verbose_name=_('Country flag'), upload_to=get_random_name_image)
    map_preview = models.ImageField(upload_to=get_random_name_image, null=True, blank=True, default=None)

    description = models.TextField(max_length=1000, blank=True, default='')
    data_source = models.TextField(max_length=500, blank=True, default='')
    data_source_description = models.TextField(max_length=1000, blank=True, default='')
    health_data_source = models.TextField(max_length=500, blank=True, default='')
    health_data_source_description = models.TextField(max_length=1000, blank=True, default='')

    date_of_join = models.DateField(null=True, blank=True, default=None)
    date_schools_mapped = models.DateField(null=True, blank=True, default=None)

    benchmark_metadata = JSONField(null=True, default=dict)

    country_disclaimer = models.CharField(max_length=500, null=True, blank=True)

    # Curated by the Giga team, independent of last_weekly_status.integration_status (pipeline progress).
    school_data_type = models.CharField(
        max_length=32,
        choices=SCHOOL_DATA_TYPE_CHOICES,
        default=SCHOOL_DATA_TYPE_NOT_MAPPED,
    )

    # IANA name of the timezone that defines the country's local day for live data aggregation.
    # Change it only together with the recalculation of the affected days, or the edge days keep UTC rows.
    timezone = models.CharField(
        max_length=64,
        default='UTC',
        validators=[validate_timezone_name],
        help_text=_('IANA timezone that defines the local day of the live data. Change only with a recalculation.'),
    )

    last_weekly_status = models.ForeignKey(
        'connection_statistics.CountryWeeklyStatus',
        null=True,
        blank=True,
        on_delete=models.SET_NULL,
        related_name='_country',
    )

    deleted = CustomDateTimeField(db_index=True, null=True, blank=True)

    objects = CountryManager()

    class Meta:
        ordering = ('name',)
        verbose_name = _('Country')
        verbose_name_plural = _('Countries')

    def __str__(self):
        return f'{self.name}'

    def invalidate_country_related_cache(self):
        code = str(self.code).lower()
        cache_manager.invalidate((
            'GLOBAL_STATS*',
            'COUNTRIES_LIST*',
            'COUNTRY_INFO_pk_{0}'.format(code),
            'SCHOOLS_{0}_*'.format(code),
            'CONNECTIVITY_CONFIGURATIONS_STATS_*_country_id_*{}*'.format(self.id),
            'DATA_LAYER_INFO_*_country_id_*{}*'.format(self.id),
            '*GLOBAL_COUNTRY_SEARCH_MAPPING_*',
            '*V2_ENTITY_COUNTRIES_LIST_*',
            "*V2_ENTITY_LAYERS_LIST_*",
            "*V2_ENTITY_FILTERS_LIST_*",
            "*V2_ENTITY_COUNTRY_DETAIL_pk_{0}".format(code),
            "*V2_ENTITY_LIST_{0}_*".format(code),
            "*V2_ENTITY_*_country_id_\\['{0}'\\]*".format(code),
            "*V2_ENTITY_*_country_id_{0}*".format(code),
        ))

    def save(self, *args, **kwargs):
        super().save(*args, **kwargs)
        self.invalidate_country_related_cache()
        # cache_manager.invalidate('COUNTRY_BOUNDARY')

    def delete(self, *args, **kwargs):
        force = kwargs.pop('force', False)

        if force:
            super().delete(*args, **kwargs)
        else:
            self.deleted = timezone.now()
            self.save()

        for school in self.schools.all():
            school.delete()

        self.daily_status.all().update(deleted=timezone.now())
        self.weekly_status.all().update(deleted=timezone.now())

        self.invalidate_country_related_cache()

    def _calculate_batch_avg_distance_school(self, points):
        earth_radius = 6371.0088
        dist = DistanceMetric.get_metric('haversine')
        distances = dist.pairwise(np.radians(points))
        indexes = np.tril_indices(n=distances.shape[0], k=-1, m=distances.shape[1])
        return earth_radius * np.mean(distances[indexes])

    def calculate_avg_distance_school(self):
        schools_count = self.schools.count()
        schools_point = self.schools.annotate(
            lon=models.Func(models.F('geopoint'), function='ST_X', output_field=models.FloatField()),
            lat=models.Func(models.F('geopoint'), function='ST_Y', output_field=models.FloatField()),
        ).values_list('lat', 'lon')

        if schools_count < 2:
            return None
        elif schools_count < 5000:
            return self._calculate_batch_avg_distance_school(schools_point)
        else:
            kmeans = MiniBatchKMeans(n_clusters=5000, batch_size=250, random_state=0).fit(schools_point)
            return self._calculate_batch_avg_distance_school(kmeans.cluster_centers_)

    def _clear_data_country(self):
        from proco.connection_statistics.models import CountryWeeklyStatus

        for school in self.schools.all():
            school.delete()

        for daily_status in self.daily_status.all():
            daily_status.delete()

        for weekly_status in self.weekly_status.all():
            weekly_status.delete()

        first_weekly_status = CountryWeeklyStatus.objects.create(country=self)
        self.last_weekly_status = first_weekly_status
        self.save(update_fields=('last_weekly_status',))


class CountryAdminMetadata(BaseModelMixin, BBoxMixin):
    country = models.ForeignKey(
        Country,
        related_name='country_admins',
        null=True,
        blank=True,
        db_index=True,
        on_delete=models.CASCADE,
    )

    LAYER_NAME_ADMIN0 = 'adm0'  # Country
    LAYER_NAME_ADMIN1 = 'adm1'  # State
    LAYER_NAME_ADMIN2 = 'adm2'  # City

    LAYER_NAME_CHOICES = (
        (LAYER_NAME_ADMIN0, 'Admin 0'),
        (LAYER_NAME_ADMIN1, 'Admin 1'),
        (LAYER_NAME_ADMIN2, 'Admin 2'),
    )

    layer_name = models.CharField(
        max_length=10,
        choices=LAYER_NAME_CHOICES,
        verbose_name='Layer Name',
        default=LAYER_NAME_ADMIN1,
    )

    name = models.CharField(
        max_length=255,
        null=False,
        verbose_name='Name',
        db_index=True,
    )
    name_en = models.CharField(max_length=255, blank=True, null=True)
    description = models.CharField(max_length=255, blank=True, null=True)
    description_ui_label = models.CharField(max_length=255, default='Admins')

    giga_id_admin = models.CharField(max_length=50, blank=True, null=True)
    mapbox_id = models.CharField(max_length=100, blank=True, null=True)

    parent = models.ForeignKey(
        'self',
        related_name='children',
        null=True,
        blank=True,
        db_index=True,
        on_delete=models.SET_NULL,
    )

    class Meta:
        ordering = ('id',)

    def __str__(self):
        return f'{self.name} - {self.name_en} - {self.country}'
