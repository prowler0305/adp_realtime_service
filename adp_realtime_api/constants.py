from flask import current_app as realtime_service_app
DATETIME_FORMAT = realtime_service_app.config.get("DATETIME_FORMAT")
TIME_AGG_CHOICES = ["1M", "5M", "QH", "HR", "DY", "IW", "WK", "MO", "YR"]
