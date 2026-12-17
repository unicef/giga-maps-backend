class AppConfig(object):

    @property
    def school_master_update_email_subject_format(self):
        """format for the email subject when an API Key is generated for a Public API."""
        return '%s - School Master Data Source has updated records'

    @property
    def school_master_update_email_message_format(self):
        """format for the email message when an API Key is generated for a Public API."""
        return """We would like to inform you that the School Master Data Source has been updated with new records. Kindly review the details on your dashboard.

        {dashboard_url}{delete_msg}{error_msg}"""

    @property
    def school_master_records_to_review_email_subject_format(self):
        """format for the email subject when an API Key is generated for a Public API."""
        return '%s - Reminder Mail - School Master Data Source has records to review'

    @property
    def school_master_records_to_review_email_message_format(self):
        """format for the email message when an API Key is generated for a Public API."""
        return """The School Master Data Source contains records that require review. We kindly request that you review these records and take any necessary actions from your end. This will ensure that the application users can access the updated data.

        Please check your dashboard for the details.

        {dashboard_url}
        """

    @property
    def health_master_update_email_subject_format(self):
        """format for the email subject when an API Key is generated for a Public API."""
        return '%s - Health Master Data Source has updated records'


    @property
    def health_master_update_email_message_format(self):
        """format for the email message when an API Key is generated for a Public API."""
        return """We would like to inform you that the Health Master Data Source has been updated with new records. Kindly review the details on your dashboard.

        {dashboard_url}{delete_msg}{error_msg}"""

    @property
    def qos_freshness_active_window_days(self):
        """Countries with a new QoS version pulled within these days are checked for freshness."""
        return 30

    @property
    def qos_freshness_max_hours_without_new_version(self):
        """QoS data of a country is stale when no new upstream version was pulled within these hours."""
        return 24

    @property
    def qos_freshness_max_days_without_aggregated_data(self):
        """QoS data of a country is stale when its last aggregated QoS day is older than these days."""
        return 2

    @property
    def late_live_data_lookback_hours(self):
        """Live measurements pulled within these hours are checked for days that were already aggregated."""
        return 48

    @property
    def late_live_data_max_age_days(self):
        """Oldest day, in days before today, that is re-aggregated. RealTimeConnectivity keeps 30 days."""
        return 28

    @property
    def late_live_data_qos_keep_hours(self):
        """QoS rows pulled within these hours are kept by the cleanup, so the next late data check still sees them."""
        return 24


app_config = AppConfig()
