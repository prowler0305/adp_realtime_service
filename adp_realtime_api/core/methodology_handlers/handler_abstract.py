import inspect
import logging
import time
from abc import ABCMeta, abstractmethod
from collections import namedtuple
from datetime import datetime as dt

import pytz
from flask import current_app as realtime_service_app

from adp_realtime_api.constants import DATETIME_FORMAT
from adp_realtime_api.core import ID_TIME_AGG_FORMATTER
from dynamic_config import DynamicConfig

try:
    from typing import Literal, Optional
except ImportError:
    from typing_extensions import Literal

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False
handler.setFormatter(logging.Formatter(ID_TIME_AGG_FORMATTER))
logger.addHandler(handler)


class MethodHandlerAbstract(metaclass=ABCMeta):
    def __init__(self, detection_def_comp, conn_def_comp, extra_log_attributes: Optional[dict]):
        self._det_def = detection_def_comp
        self._conn_def = conn_def_comp
        self._extra_log_attributes = extra_log_attributes
        self._process_start_time = None
        self._update_details_dict = dict()
        self._results_obj = None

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

    @property
    def process_start_time(self) -> Optional[float]:
        return self._process_start_time

    @process_start_time.setter
    def process_start_time(self, value):
        self._process_start_time = value

    @property
    def update_details_dict(self) -> dict:
        return self._update_details_dict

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
    def _enforce_caps(self, **kwargs):
        pass

    def _retrieve_source_data(self, **kwargs) -> bool:
        """
        Retrieves the needed standardized data from a source database and executes the populated methodology statement
        for the detection_id being processed.

        For `internal` SQL based methodologies this means that the returned database result set will already be close
        if not exactly the state and structure expected for the BaselineResult table.

        :param kwargs:
        :return: True/False
        """
        return_code = False
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {inspect.currentframe().f_code.co_name} method", extra=self.extra_log_attributes)
        return_code = self._results_obj.retrieve()
        self.update_details_dict.update(dict(FETCHED_RECORDS=self._results_obj.raw_source_row_count,
                                             FETCH_DURATION=time.time() - self.process_start_time,
                                             PROCESS_DURATION=time.time() - self.process_start_time,
                                             PROCESS_STAGE=inspect.currentframe().f_code.co_name))
        if DynamicConfig.get_logging_detail_level() >= 11:
            logger.info(f"Retrieved data summary: {self._results_obj.raw_source_head(num_rows=20)}",
                        extra=self.extra_log_attributes)
        if DynamicConfig.get_logging_detail_level() >= 3:
            logger.info(f"Update payload: {self.update_details_dict}", extra=self.extra_log_attributes)
        return return_code

    def process_realtime(self, **kwargs) -> namedtuple:
        """

        :param kwargs:
        :return:
        """
        process_results_tuple = namedtuple("ProcessResults", ["status", "extra"])
        process_results = False
        self.process_start_time = time.time()
        self.update_details_dict.update(dict(PIPELINE_LAST_ATTEMPT_START_TIME=dt.now(pytz.UTC).strftime(DATETIME_FORMAT)))
        if self._retrieve_source_data():
            if self._prep_source_for_processing():
                if self._process_prepped_source_data():
                    if self._prep_result_structure():
                        self._enforce_caps()
                        if self._clean_up_expired():
                            process_results = self._write_to_destination()
        return process_results_tuple(process_results, None)

    def _write_to_destination(self, **kwargs):
        """

        :param kwargs:
        :return: True/False
        """
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {inspect.currentframe().f_code.co_name} method", extra=self.extra_log_attributes)
        self.update_details_dict.update(dict(PROCESS_DURATION=time.time() - self.process_start_time,
                                             PROCESS_STAGE=inspect.currentframe().f_code.co_name))
        write_results_nt = self._results_obj.write_out_final_dataframe()
        if write_results_nt.return_code:
            if isinstance(write_results_nt.write_detail_metadata, dict):
                self.update_details_dict.update(write_results_nt.write_detail_metadata)
            self.update_details_dict.update(dict(
                T_LAST_RUN_UTC=self._results_obj.last_run_utc_str_format,
                PROCESS_DURATION=time.time() - self.process_start_time,
                PROCESS_STAGE=inspect.currentframe().f_code.co_name,
                ROWS_TO_INSERT=self._results_obj.final_baseline_data_row_count,
                PIPELINE_LAST_SUCCESSFUL_COMPLETION_TIME=dt.now(pytz.UTC).strftime(DATETIME_FORMAT)))
        return write_results_nt.return_code
