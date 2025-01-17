from abc import abstractmethod
from types import MappingProxyType
from typing import Optional

from flask import current_app as realtime_service_app
from adp_realtime_api.core.methodology_handlers.handler_abstract import MethodHandlerAbstract
from adp_realtime_api.core import ID_TIME_AGG_EXEC_FORMATTER, ID_TIME_AGG_FORMATTER
from adp_realtime_api.services.database import DatabaseUtility
from adp_realtime_api.core.connection_def_component import ConnectionDefinitionUtility
from adp_realtime_api.core.detection_def_component import DetectionDefinitionUtility
from adp_realtime_api.services.email import EmailServices
import inspect
import logging
from dynamic_config import DynamicConfig

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False
handler.setFormatter(logging.Formatter(ID_TIME_AGG_FORMATTER))
logger.addHandler(handler)

class InternalViaApiHandler(MethodHandlerAbstract):
    _extra_log_attributes = None
    _process_duration = None
    email_service = EmailServices()

    @classmethod
    def extra_log_attributes(cls):
        return None if cls._extra_log_attributes is None else MappingProxyType(cls._extra_log_attributes)

    @property
    def database_comp(self) -> Optional[DatabaseUtility]:
        try:
            return self._database_comp
        except AttributeError:
            return None

    @property
    def det_def(self) -> Optional[DetectionDefinitionUtility]:
        try:
            return self._det_def
        except AttributeError:
            return None

    @property
    def process_duration(self) -> Optional[float]:
        return self._process_duration

    @process_duration.setter
    def process_duration(self, value):
        self._process_duration = value

    @classmethod
    def process_setup(cls, extra_log_attributes: Optional[dict]):
        if isinstance(extra_log_attributes, dict):
            if extra_log_attributes.get("execution_key"):
                setattr(cls, "_extra_log_attributes", extra_log_attributes)
                handler.setFormatter(logging.Formatter(ID_TIME_AGG_EXEC_FORMATTER))
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {cls.__name__} process method", extra=cls.extra_log_attributes())

    @abstractmethod
    def process(self, detection_def_comp: DetectionDefinitionUtility, conn_def_comp: ConnectionDefinitionUtility, **kwargs):
        pass

    @abstractmethod
    def build_raw_results(self, **kwargs):
        pass

    @abstractmethod
    def process_source_data(self, **kwargs):
        pass

    @abstractmethod
    def prep_for_write(self, **kwargs):
        pass

    @abstractmethod
    def clean_up_expired(self, **kwargs):
        pass

    @abstractmethod
    def write_to_destination(self, **kwargs):
        pass

    @abstractmethod
    def update_definition_run_type(self, **kwargs):
        pass


class InternalViaApiService(object):
    """
    Factory builder for a abstract concrete class
    """
    def __call__(self, **kwargs):
        if DynamicConfig.get_logging_detail_level()>=1:
            realtime_service_app.logger.info(f"Created instance of {repr(InternalViaApiHandler)}")
        return InternalViaApiHandler()
