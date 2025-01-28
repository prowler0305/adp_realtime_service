import os
from distutils.util import strtobool


class BaseConfig:
    SECRET_KEY = os.environ.get("adp_realtime_api_secret_key") or "andrew_did_it"
    JSON_SORT_KEYS = False
    PROPAGATE_EXCEPTIONS = True
    THREADED = True
    PREFERRED_URL_SCHEME = "https"
    USE_RELOADER = False
    EMAIL_SERVICE_ENABLED = False
    MAIL_SERVER = "Corpmta.uscc.com"
    MAIL_PORT = 25
    MAIL_DEBUG = False
    EXECUTION_KEY_LENGTH = int(os.environ.get("execution_key_length", "15")) if int(
        os.environ.get("execution_key_length", "15")) <= 15 else 15
    MAIL_DEFAULT_SENDER = 'ADP_Realtime_Service@noreply.com'
    MAX_PER_PAGE_CAP = int(os.environ.get("max_per_page_cap", "5000"))
    CONFIG_FILE = os.environ.get("config_file")
    DATETIME_FORMAT = os.environ.get("datetime_format", "%Y-%m-%d %H:%M:%S")
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    DB_HOST = os.environ.get("db_host", "KPISDEV.USCC.COM")
    DB_PORT = os.environ.get("db_port", "1521")
    SERVICE_NAME = os.environ.get("service_name", "KPISDEV_APP")
    DB_USER = os.environ.get('db_user')
    DB_PASS = os.environ.get('db_pass')
    SQLALCHEMY_DATABASE_URI = f"oracle+cx_oracle://{DB_USER}:{DB_PASS}@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST={DB_HOST})(PORT={DB_PORT}))(CONNECT_DATA=(SERVICE_NAME={SERVICE_NAME})))/?encoding=UTF-8&nencoding=UTF-8"


class LocalConfig(BaseConfig):
    DEBUG = strtobool(os.environ.get("DEBUG", "True"))
    PORT = int(os.environ.get("PORT", 5002))
    HOST = os.environ.get("HOST") or "localhost"
    PREFERRED_URL_SCHEME = "http"
    SQLALCHEMY_ECHO = False
    USE_RELOADER = True
    CONFIG_SERVICE_URL = f"{os.environ.get('config_service_url', 'http://localhost:5000')}/api/v1"


class DevelopmentConfig(BaseConfig):
    DEBUG = True
    PORT = int(os.environ.get("PORT", 8080))
    HOST = os.environ.get("HOST", "0.0.0.0")
    CONFIG_SERVICE_URL = f"{os.environ.get('config_service_url', 'http://adp-config-service.sa1036-dev.svc.cluster.local:8080')}/api/v1"


class QaConfig(BaseConfig):
    DEBUG = True
    PORT = int(os.environ.get("PORT", 8080))
    HOST = os.environ.get("HOST", "0.0.0.0")
    CONFIG_SERVICE_URL = f"{os.environ.get('config_service_url', 'http://adp-config-service.sa1036-qa.svc.cluster.local:8080')}/api/v1"


class UatConfig(BaseConfig):
    DEBUG = strtobool(os.environ.get("DEBUG", "True"))
    PORT = int(os.environ.get('PORT', 8080))
    HOST = os.environ.get('HOST') or '0.0.0.0'
    CONFIG_SERVICE_URL = f"{os.environ.get('config_service_url', 'http://adp-config-service.sa1036-uat.svc.cluster.local:8080')}/api/v1"


class StgConfig(BaseConfig):
    DEBUG = False
    PORT = int(os.environ.get("PORT", 8080))
    HOST = os.environ.get("HOST", "0.0.0.0")
    CONFIG_SERVICE_URL = f"{os.environ.get('config_service_url', 'http://adp-config-service.sa1036-stg.svc.cluster.local:8080')}/api/v1"


class ProductionConfig(BaseConfig):
    DEBUG = False
    PORT = int(os.environ.get("PORT", 8080))
    HOST = os.environ.get("HOST", "0.0.0.0")
    DB_HOST = os.environ.get("db_host", "KPISPRD.USCC.COM")
    DB_PORT = os.environ.get("db_port", "1523")
    SERVICE_NAME = os.environ.get("service_name", "KPISPRD_APP")
    CONFIG_SERVICE_URL = f"{os.environ.get('config_service_url', 'http://adp-config-service.sa1036-prod.svc.cluster.local:8080')}/api/v1"
    SQLALCHEMY_DATABASE_URI = f"oracle+cx_oracle://{BaseConfig.DB_USER}:{BaseConfig.DB_PASS}@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST={DB_HOST})(PORT={DB_PORT}))(CONNECT_DATA=(SERVICE_NAME={SERVICE_NAME})))/?encoding=UTF-8&nencoding=UTF-8"
