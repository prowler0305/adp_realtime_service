import inspect
import logging
import time
from collections import namedtuple
from datetime import datetime as dt
from typing import Optional
import pytz

from flask import current_app as realtime_service_app

from adp_realtime_api.constants import DATETIME_FORMAT
from adp_realtime_api.core import ID_TIME_AGG_EXEC_FORMATTER, ID_TIME_AGG_FORMATTER
from adp_realtime_api.core.connection_def_component import ConnectionDefinitionUtility
from adp_realtime_api.core.detection_def_component import DetectionDefinitionUtility
from adp_realtime_api.core.methodology_handlers.handler_abstract import MethodHandlerAbstract
from adp_realtime_api.core.results import ResultsPolars
from adp_realtime_api.services.database import DatabaseUtility
from adp_realtime_api.services.email import EmailServices
from dynamic_config import DynamicConfig

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False
handler.setFormatter(logging.Formatter(ID_TIME_AGG_FORMATTER))
logger.addHandler(handler)


class FixedHandler(MethodHandlerAbstract):
    _extra_log_attributes = None
    _process_duration = None
    _process_start_time = None
    _database_comp = None
    _det_def = None
    email_service = EmailServices()

    @classmethod
    def extra_log_attributes(cls) -> dict:
        return None if cls._extra_log_attributes is None else cls._extra_log_attributes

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
    def process_start_time(self) -> Optional[float]:
        return self._process_start_time

    @process_start_time.setter
    def process_start_time(self, value):
        self._process_start_time = value

    @property
    def process_duration(self) -> Optional[float]:
        return self._process_duration

    @process_duration.setter
    def process_duration(self, value):
        self._process_duration = value

    @property
    def update_details_dict(self) -> dict:
        try:
            return self._update_details_dict
        except AttributeError:
            setattr(self,'_update_details_dict',dict())
            return self._update_details_dict

    @property
    def cleared_to_cleanup(self) -> bool:
        try:
            return self._cleared_to_cleanup
        except AttributeError:
            return False

    @cleared_to_cleanup.setter
    def cleared_to_cleanup(self, value):
        setattr(self, '_cleared_to_cleanup', value)

    @property
    def clean_up_expired(self) -> bool:
        if self.cleared_to_cleanup:
            return self._clean_up_expired()

    @classmethod
    def process_setup(cls, extra_log_attributes: Optional[dict]):
        if isinstance(extra_log_attributes, dict):
            if extra_log_attributes.get("execution_key"):
                setattr(cls, "_extra_log_attributes", extra_log_attributes)
                handler.setFormatter(logging.Formatter(ID_TIME_AGG_EXEC_FORMATTER))
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {cls.__name__} process method", extra=cls.extra_log_attributes())

    def process(self, detection_def_comp: DetectionDefinitionUtility, conn_def_comp: ConnectionDefinitionUtility,
                extra_log_attributes: Optional[dict] = None, **kwargs) -> namedtuple:
        """

            :param detection_def_comp:
            :param conn_def_comp:
            :param extra_log_attributes:
            :param kwargs:
            :return:
            """
        process_results_tuple = namedtuple("ProcessResults", ["status", "extra"])
        process_results = False
        if extra_log_attributes is None:
            extra_log_attributes = dict(detection_id=detection_def_comp.detection_id,
                                        time_aggregation=detection_def_comp.time_aggregation)
        self.process_setup(extra_log_attributes=extra_log_attributes)
        self._database_comp = DatabaseUtility(detection=detection_def_comp, connection=conn_def_comp,
                                              extra_log_attributes=self.extra_log_attributes())
        self._det_def = detection_def_comp
        setattr(self,'_update_details_dict',dict())
        self.process_start_time = time.time()
        self.update_details_dict.update(
            dict(PIPELINE_LAST_ATTEMPT_START_TIME=dt.now(pytz.UTC).strftime(DATETIME_FORMAT)))
        if self._retrieve_source_data():
            if self._process_prepped_source_data():
                if self._prep_result_structure():
                    process_results = self._write_to_destination()
        return process_results_tuple(process_results, None)

    def _retrieve_source_data(self, **kwargs) -> bool:
        """
            Retrieves the needed standardized data from a source database and executes the populated methodology statement
            for the detection_id being processed.

            For `internal` SQL based methodologies this means that the returned database result set will already be close
            if not exactly the state and structure expected for the BaselineResult table.

            :param kwargs:
            :return: True/False
            """
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {inspect.currentframe().f_code.co_name} method", extra=self.extra_log_attributes())
        return_code = self.database_comp.retrieve_via_polars()
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Shape of data retrieved: {self.database_comp.results_obj.original_source_shape}",
                        extra=self.extra_log_attributes())
        if not return_code:
            return return_code
        self.database_comp.new_last_run_utc_dt = self.database_comp.results_obj.last_run_utc_datetime_obj
        if self.database_comp.detected_results_min_max_dates() > self.database_comp.results_obj.max_val(
                'date_time_utc'):
            # if there are already detected_results with timestamp after the definition configured
            self.database_comp.new_last_run_utc_dt = min(self.database_comp.detected_results_max_dates().values())
            self.database_comp.lock_new_last_run_utc()
            self.update_details_dict.update(dict(T_LAST_RUN_UTC=self.database_comp.new_last_run_utc_str,
                                                 ADVANCE_HISTORY=dict(
                                                     OLD_LAST_RUN_UTC=self.det_def.realtime_current_time_agg_last_run_utc,
                                                     ADVANCE_TIME=dt.now(pytz.UTC).strftime(DATETIME_FORMAT),
                                                     NEW_LAST_RUN_UTC=self.database_comp.new_last_run_utc_str),
                                                 FETCHED_RECORDS=self.database_comp.results_obj.row_count,
                                                 FETCH_DURATION=time.time() - self.process_start_time,
                                                 PROCESS_DURATION=time.time() - self.process_start_time,
                                                 PROCESS_STAGE=inspect.currentframe().f_code.co_name))
            return False
        self.update_details_dict.update(dict(FETCHED_RECORDS=self.database_comp.results_obj.row_count,
                                             FETCH_DURATION=time.time() - self.process_start_time,
                                             PROCESS_DURATION=time.time() - self.process_start_time,
                                             PROCESS_STAGE=inspect.currentframe().f_code.co_name))
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Retrieved Data shape: {self.database_comp.results_obj.original_source_shape}",
                        extra=self.extra_log_attributes())
        return True

    def _prep_source_for_processing(self, **kwargs) -> bool:
        """
            This method is not needed for those classified as `Fixed` methodologies
            :param kwargs:
            :return: True/False
            """
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {inspect.currentframe().f_code.co_name} method", extra=self.extra_log_attributes())
        self.update_details_dict.update(dict(PROCESS_DURATION=time.time() - self.process_start_time,
                                             PROCESS_STAGE=inspect.currentframe().f_code.co_name))
        return True

    def _process_prepped_source_data(self, **kwargs) -> bool:
        """
            This method is not needed for those classified as `internal` methodologies
            :param kwargs:
            :return: True/False
            """
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {inspect.currentframe().f_code.co_name} method", extra=self.extra_log_attributes())

        self.database_comp._detected_results_obj = ResultsPolars(extra_log_attributes=self.extra_log_attributes())
        self.database_comp.detected_results_obj.original_source_data = self.database_comp.results_obj.original_df
        self.database_comp.new_last_run_utc_dt = self.database_comp.results_obj.last_run_utc_datetime_obj
        self.database_comp.rows_inserted = self.database_comp.results_obj.row_count
        self.update_details_dict.update(dict(PROCESS_DURATION=time.time() - self.process_start_time,
                                             PROCESS_STAGE=inspect.currentframe().f_code.co_name))
        return True

    def _prep_result_structure(self, **kwargs) -> bool:
        """
            To ensure the most consistent and performant result set for writing out to the ADP BaselineResult table, the
            dataframe needs to be validated to ensure that any extra columns not known to the BaselineResult table are
            removed, and any columns defined by the BaselineResults, that are optional (i.e. nullable), are added.

            If any columns that are missing that are required by the table (i.e. not nullable) then record and processing
            has to be stop.

            :param kwargs:
            :return: True/False
            """
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {inspect.currentframe().f_code.co_name} method", extra=self.extra_log_attributes())
        # Validate dataframe has same columns as detected_results table
        validate_col_nt = self.database_comp.detected_results_obj.validate_columns()
        self.update_details_dict.update(dict(PROCESS_DURATION=time.time() - self.process_start_time,
                                             PROCESS_STAGE=inspect.currentframe().f_code.co_name))
        if not validate_col_nt.return_code:
            if validate_col_nt.missing_columns_set is not None:
                logger.warning(f"Columns {validate_col_nt.missing_columns_set} are required to exist. Attempting "
                               f"to add any columns that are allowed to be nullable.",
                               extra=self.extra_log_attributes())
            add_cols_nt = self.database_comp.detected_results_obj.add_missing_columns(
                missing_columns=validate_col_nt.missing_columns_set)
            if not add_cols_nt.return_code:
                logger.warning(f"The following columns are essential {add_cols_nt.essential_columns_list}, and can "
                               f"not be null. Repair Methodology Template.", extra=self.extra_log_attributes())
                return False

            if validate_col_nt.extra_column_set is not None:
                logger.warning(
                    f"Source data columns does not match Detected_Results table columns, result set has columns "
                    f"{validate_col_nt.extra_column_set} which will be truncated.", extra=self.extra_log_attributes())
                self.database_comp.detected_results_obj.truncate_result_set()
        self.database_comp.remove_duplicate_detected_results_before_write()
        self.update_details_dict.update(dict(PROCESS_DURATION=time.time() - self.process_start_time,
                                             PROCESS_STAGE=inspect.currentframe().f_code.co_name))
        self.database_comp.new_last_run_utc_dt = self.database_comp.detected_results_obj.last_run_utc_datetime_obj
        self.database_comp.rows_inserted = self.database_comp.detected_results_obj.row_count
        return True

    def _clean_up_expired(self, **kwargs) -> bool:
        """
            Cleanup any previously existing Baseline Results to prepare to replace with the new built result set. If we
            can't clean up then we need to inform the platform maintainers right away.

            :param kwargs:
            :return: True/False
            """
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {inspect.currentframe().f_code.co_name} method", extra=self.extra_log_attributes())
        self.update_details_dict.update(dict(PROCESS_DURATION=time.time() - self.process_start_time,
                                             PROCESS_STAGE=inspect.currentframe().f_code.co_name))
        return True

    def _write_to_destination(self, **kwargs):
        """
            Write out the baseline result set to the ADP platforms BaselineResult table.

            :param kwargs:
            :return: True/False
            """
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(msg=f"In the {inspect.currentframe().f_code.co_name} method", extra=self.extra_log_attributes())
        self.update_details_dict.update(dict(PROCESS_DURATION=time.time() - self.process_start_time,
                                             PROCESS_STAGE=inspect.currentframe().f_code.co_name))
        write_results = self.database_comp.write_out_results(
            writable_data=self.database_comp.detected_results_obj.writable_source_data)
        if write_results.return_code:
            if isinstance(write_results.write_detail_metadata, dict):
                self.update_details_dict.update(write_results.write_detail_metadata)
            self.update_details_dict.update(dict(
                T_LAST_RUN_UTC=self.database_comp.detected_results_obj.last_run_utc_str_format,
                PROCESS_DURATION=time.time() - self.process_start_time,
                PROCESS_STAGE=inspect.currentframe().f_code.co_name,
                ROWS_TO_INSERT=self.database_comp.detected_results_obj.row_count,
                PIPELINE_LAST_SUCCESSFUL_COMPLETION_TIME=dt.now(pytz.UTC).strftime(DATETIME_FORMAT)))
        return write_results.return_code


class FixedService(object):
    """
        Factory builder for a abstract concrete class
        """

    def __call__(self, **kwargs):
        if DynamicConfig.get_logging_detail_level() >= 1:
            realtime_service_app.logger.info(f"Created instance of {repr(FixedHandler)}")
        return FixedHandler()
