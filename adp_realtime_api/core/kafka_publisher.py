import logging
from collections import namedtuple
from datetime import datetime
from typing import Union, Optional, Any, TYPE_CHECKING
from flask import current_app as realtime_service_app
from adp_realtime_api import db
from adp_realtime_api.constants import DATETIME_FORMAT
from adp_realtime_api.core import ID_TIME_AGG_FORMATTER, ID_TIME_AGG_EXEC_FORMATTER
from adp_realtime_api.core.connection_def_component import ConnectionDefinitionUtility
from adp_realtime_api.core.detection_def_component import DetectionDefinitionUtility
from adp_realtime_api.database_utils.database_reflection import BaselineResults, DetectedResults
from dynamic_config import DynamicConfig
from sqlalchemy.exc import DatabaseError, OperationalError, DBAPIError, TimeoutError, IntegrityError

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False
handler.setFormatter(logging.Formatter(ID_TIME_AGG_FORMATTER))
logger.addHandler(handler)

class KafkaPublisherUtility(object):
    """
    Placeholder Class method for Kafka Publisher Component to be populated later
    Current assumption will be that kafka configuration information including host/topics/credentials (except passwords) etc will come from
    either config/env or DynamicConfig.  Passwords will come from sealed secrets.  This means the constructor does not require them as input
    """
    def __init__(self, detection: DetectionDefinitionUtility, connection: ConnectionDefinitionUtility, extra_log_attributes: dict = None):
        self._detection: DetectionDefinitionUtility = detection
        self._connection: ConnectionDefinitionUtility = connection
        self._extra_log_attributes = self.__set_formatter(extra_log_attributes)
        self._content: Optional[list] = None

    @property
    def content(self):
        return self._content

    @content.setter
    def content(self, value):
        self._content = value

    @property
    def extra_log_attributes(self):
        return self._extra_log_attributes

    @property
    def det_def(self) -> DetectionDefinitionUtility:
        return self._detection

    @property
    def conn_def(self) -> ConnectionDefinitionUtility:
        return self._connection

    def __set_formatter(self, extra_log_attributes: dict) -> dict:
        """
        Updates the log handlers formatter to include the execution_key if the dictionary contains the `execution_key`.
        If not then returns a dict of just detection_id and time_aggregation to be used for logging.
        :param extra_log_attributes:
        :return: dict of logging values to be used
        """
        if extra_log_attributes is not None and "execution_key" in extra_log_attributes.keys():
            handler.setFormatter(logging.Formatter(ID_TIME_AGG_EXEC_FORMATTER))
            return extra_log_attributes
        return dict(detection_id=self._detection.detection_id, time_aggregation=self._detection.time_aggregation)

    def publish(self, data_to_publish):
        """
        Code to publish content to kafka instance
        :return:
        """
        pass

    def update_publish_flag(self) -> bool:
        """
        Detected Results table needs to be updated and have published flag set to true for all records successfully published to Kafka
        :return:
        """
        pass