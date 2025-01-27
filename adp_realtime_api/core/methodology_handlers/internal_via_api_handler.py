from abc import abstractmethod
from types import MappingProxyType
from typing import Optional

from flask import current_app as realtime_service_app
from adp_realtime_api.core.methodology_handlers.handler_abstract import MethodHandlerAbstract
from adp_realtime_api.core import ID_TIME_AGG_EXEC_FORMATTER, ID_TIME_AGG_FORMATTER
from adp_realtime_api.resources.errors import InternalServerError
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

    def __init__(self, detection_def_comp: DetectionDefinitionUtility,
                 conn_def_comp: ConnectionDefinitionUtility, extra_log_attributes: dict):
        super().__init__(detection_def_comp, conn_def_comp, extra_log_attributes)
        self._cleared_to_cleanup = ""
        self.__process_setup()
        self._process_duration = None
        self._update_details_dict = dict()
        self._process_start_time = None

    @property
    def det_def(self) -> DetectionDefinitionUtility:
        return self._det_def

    @property
    def conn_def(self):
        return self._conn_def

    @property
    def extra_log_attributes(self):
        return None if self._extra_log_attributes is None else MappingProxyType(self._extra_log_attributes)

    @property
    def database_comp(self) -> Optional[DatabaseUtility]:
        try:
            return self._database_comp
        except AttributeError:
            return None

    @property
    def process_duration(self) -> Optional[float]:
        return self._process_duration

    @process_duration.setter
    def process_duration(self, value):
        self._process_duration = value

    @property
    def cleared_to_cleanup(self) -> bool:
        return self._cleared_to_cleanup == realtime_service_app.config.get("SECRET_KEY")

    @cleared_to_cleanup.setter
    def cleared_to_cleanup(self, value: str):
        self._cleared_to_cleanup = value

    @property
    def clean_up_expired(self):
        return self._clean_up_expired()


    def __process_setup(self):
        if isinstance(self.extra_log_attributes, dict):
            self._extra_log_attributes.update(dict(detection_id=self.det_def.detection_id,
                                                   time_aggregation=self.det_def.time_aggregation))
            if self.extra_log_attributes.get("execution_key"):
                handler.setFormatter(logging.Formatter(ID_TIME_AGG_EXEC_FORMATTER))

    def process(self, **kwargs):
        pass

    def _retrieve_source_data(self, **kwargs):
        pass

    def _prep_source_for_processing(self, **kwargs):
        pass

    def _process_prepped_source_data(self, **kwargs):
        pass

    def _prep_result_structure(self, **kwargs):
        pass

    def _clean_up_expired(self, **kwargs):
        pass

    def _write_to_destination(self, **kwargs):
        pass


class InternalViaApiService(object):
    """
    Factory builder for a abstract concrete class
    """
    def __call__(self, **kwargs):
        if kwargs.get("detection_def_comp") is None or kwargs.get("conn_def_comp") is None or kwargs.get("extra_log_attributes") is None:
            realtime_service_app.logger.error(f"Missing one or more required parameters to create service {repr(InternalViaApiHandler)}. Keys provided: {kwargs.keys()}")
            raise InternalServerError
        realtime_service_app.logger.info(f"Created instance of {repr(InternalViaApiHandler)}")
        return InternalViaApiHandler(**kwargs)
