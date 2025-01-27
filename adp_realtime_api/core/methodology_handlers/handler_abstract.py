from abc import ABCMeta, abstractmethod
try:
    from typing import Literal, Optional
except ImportError:
    from typing_extensions import Literal


class MethodHandlerAbstract(metaclass=ABCMeta):
    def __init__(self, detection_def_comp: Literal["DetectionDefinitionUtility"],
                 conn_def_comp: Literal["ConnectionDefinitionUtility"], extra_log_attributes: dict):
        self._det_def = detection_def_comp
        self._conn_def = conn_def_comp
        self._extra_log_attributes = extra_log_attributes

    @property
    @abstractmethod
    def det_def(self) -> Optional[Literal["DetectionDefinitionUtility"]]:
        pass

    @property
    @abstractmethod
    def conn_def(self) -> Optional[Literal["ConnectionDefinitionUtility"]]:
        pass

    @property
    @abstractmethod
    def extra_log_attributes(self):
        pass

    @abstractmethod
    def process(self, **kwargs):
        pass

    @abstractmethod
    def _retrieve_source_data(self, **kwargs):
        pass

    @abstractmethod
    def _prep_source_for_processing(self, **kwargs):
        pass

    @abstractmethod
    def _process_prepped_source_data(self, **kwargs):
        pass

    @abstractmethod
    def _prep_result_structure(self, **kwargs):
        pass

    @abstractmethod
    def _clean_up_expired(self, **kwargs):
        pass

    @abstractmethod
    def _write_to_destination(self, **kwargs):
        pass
