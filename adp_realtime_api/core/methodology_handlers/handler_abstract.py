from abc import ABCMeta, abstractmethod
try:
    from typing import Literal
except ImportError:
    from typing_extensions import Literal


class MethodHandlerAbstract(metaclass=ABCMeta):

    @abstractmethod
    def process(self, detection_def_comp: Literal["DetectionDefinitionUtility"],
                conn_def_comp: Literal["ConnectionDefinitionUtility"], extra_log_attributes: dict, **kwargs):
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
