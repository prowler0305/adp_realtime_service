from abc import abstractmethod
from flask import current_app as realtime_service_app
from adp_realtime_api.core.connection_def_component import ConnectionDefinitionUtility
from adp_realtime_api.core.detection_def_component import DetectionDefinitionUtility
from adp_realtime_api.core.methodology_handlers.handler_abstract import MethodHandlerAbstract


class InternalViaApiHandler(MethodHandlerAbstract):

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
    def __init__(self):
        self._instance = None

    def __call__(self, **kwargs):
        self._instance = InternalViaApiHandler()
        realtime_service_app.logger.debug(f"Created instance of {repr(self._instance)}")
        return self._instance
