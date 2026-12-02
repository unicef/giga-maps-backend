class ColorMapSchema:
    # we map both connectivity and coverage to four base colors
    GOOD = 'good'           # green
    MODERATE = 'moderate'   # yellow
    NO = 'no'               # red
    UNKNOWN = 'unknown'     # blue

    STATUS_BY_AVAILABILITY = {
        True: 'good',
        False: 'no',
        None: 'unknown',
    }
    # moderate between no and good
    STATUS_BY_CONNECTIVITY_SPEED = {
        None: 'unknown',
        0: 'no',
    }
    STATUS_BY_COVERAGE_TYPE = {
        'unknown': 'unknown',
        'no': 'no',
        '2g': 'moderate',
        '3g': 'moderate',
        '4g': 'good',
        '5g': 'good',
    }
    CONNECTIVITY_SPEED_FOR_GOOD_CONNECTIVITY_STATUS = 5 * (10 ** 6)

    # public connectivity label for the School Location CSV download, same mapping as connectivity_status
    # in the Project-Connect-Service schools_location API
    CONNECTED = 'connected'
    NOT_CONNECTED = 'not_connected'
    CONNECTIVITY_LABEL_BY_STATUS = {
        GOOD: CONNECTED,
        MODERATE: CONNECTED,
        NO: NOT_CONNECTED,
    }

    def get_connectivity_status_by_connectivity_speed(self, speed):
        if connectivity_status := self.STATUS_BY_CONNECTIVITY_SPEED.get(speed):
            return connectivity_status
        elif speed >= self.CONNECTIVITY_SPEED_FOR_GOOD_CONNECTIVITY_STATUS:
            connectivity_status = 'good'
        else:
            connectivity_status = 'moderate'
        return connectivity_status

    def get_connectivity_label_by_status(self, connectivity_status):
        """
        get_connectivity_label_by_status
            Map School.connectivity_status to the public label used by the School Location API
        :param connectivity_status: good, moderate, no, unknown or blank
        :return: connected, not_connected or unknown
        """
        return self.CONNECTIVITY_LABEL_BY_STATUS.get(connectivity_status, self.UNKNOWN)

    def get_status_by_availability(self, availability):
        return self.STATUS_BY_AVAILABILITY[availability]

    def get_coverage_status_by_coverage_type(self, coverage):
        return self.STATUS_BY_COVERAGE_TYPE[coverage]


statuses_schema = ColorMapSchema()
