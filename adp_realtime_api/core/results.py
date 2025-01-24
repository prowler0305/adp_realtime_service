import logging
from collections import namedtuple
from datetime import datetime
from typing import Union, Optional, Any
from flask import current_app as realtime_service_app
import polars
from polars.dataframe import frame

from adp_realtime_api import db
from adp_realtime_api.constants import DATETIME_FORMAT
from adp_realtime_api.core import ID_TIME_AGG_FORMATTER, ID_TIME_AGG_EXEC_FORMATTER
from adp_realtime_api.database_utils.database_reflection import BaselineResults, DetectedResults
from dynamic_config import DynamicConfig
from sqlalchemy.exc import DatabaseError, OperationalError, DBAPIError, TimeoutError

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False
handler.setFormatter(logging.Formatter(ID_TIME_AGG_FORMATTER))
logger.addHandler(handler)


class ResultsBase(object):
    def __init__(self, extra_log_attributes: dict):
        self._original_source_data = None
        self._filter_dict = None
        self._filtered_last_run_utc_datetime_obj = None
        self._filtered_df = None
        self.extra_log_attributes = extra_log_attributes
        self.__set_formatter()

    @property
    def original_source_data(self):
        return self._original_source_data

    @original_source_data.setter
    def original_source_data(self, value):
        self._original_source_data = value

    @property
    def original_source_data_columns_as_set(self):
        return set(self.original_source_data.columns)

    @property
    def filter_dict(self) -> Optional[dict]:
        return self._filter_dict

    @property
    def filtered_last_run_utc_datetime_obj(self) -> Optional[datetime]:
        return self._filtered_last_run_utc_datetime_obj

    @filter_dict.setter
    def filter_dict(self, new_value: dict):
        """
        filter_dict usage expects that the key  will be a detection_group and the value will be a datetime obj which
        will be applied to the date_time_utc column and only dates more recent than the value will be retained. This 
        method will throw TypeError if any of the values are not a datetime type.  To remove filter and cause the 
        filtered_source_data to return None set filter_dict to None.  To remove filter and cause the 
        filtered_source_data to return the unfiltered original source data set filter_dict to empty dictionary.
        :param new_value: 
        :return: 
        """
        if new_value is not None:
            if not isinstance(new_value, dict):
                raise TypeError
            elif len(new_value) > 0:
                for detection_group_name, min_dt_utc in new_value.items():
                    if not isinstance(min_dt_utc, datetime):
                        raise TypeError
        self._filter_dict = new_value

    @property
    def filtered_df(self):
        return self._filtered_df

    def __set_formatter(self):
        if isinstance(self.extra_log_attributes, dict) and "execution_key" in self.extra_log_attributes.keys():
            handler.setFormatter(logging.Formatter(ID_TIME_AGG_EXEC_FORMATTER))


class ResultsPolars(ResultsBase):
    """
    Subclass of ResultsBase that encapsulates results retrieved and interacted with using the Polars package
    """

    def __init__(self, extra_log_attributes: dict):
        super().__init__(extra_log_attributes=extra_log_attributes)

    @property
    def writable_source_data(self):
        return self.original_source_data.to_dicts()

    @property
    def original_source_shape(self):
        return None if self.original_source_data is None else self.original_source_data.shape

    @property
    def row_count(self) -> Optional[int]:
        return 0 if self.original_source_shape is None else self.original_source_data.height

    @property
    def filtered_row_count(self) -> Optional[int]:
        return self.row_count if self.filtered_df is None else self.filtered_df.height

    @property
    def filtered_shape(self):
        return None if self.filtered_df is None else self.filtered_df.shape

    @property
    def last_run_utc_datetime_obj(self) -> Optional[datetime]:
        return None if self.original_source_data is None else self.original_source_data.group_by(
            'detection_group').max().select('date_time_utc').min().item()

    @property
    def last_run_utc_str_format(self) -> Optional[str]:
        if self.last_run_utc_datetime_obj is None:
            return None
        return self.last_run_utc_datetime_obj.strftime(DATETIME_FORMAT)

    @property
    def filtered_last_run_utc_datetime_obj(self) -> Optional[datetime]:
        return self._filtered_last_run_utc_datetime_obj

    @property
    def filtered_last_run_utc_str_format(self) -> Optional[str]:
        return self.last_run_utc_str_format if self.filtered_last_run_utc_datetime_obj is None else self.filtered_last_run_utc_datetime_obj.strftime(
            DATETIME_FORMAT)

    @property
    def filter_dict(self):
        return self._filter_dict

    @filter_dict.setter
    def filter_dict(self, new_value: dict):
        super().filter_dict = new_value
        self.apply_filter()

    def apply_filter(self):
        """
        Method has expectation that the filter_dict is constructed to have the key represent the specific detection_group_name, and the value represents the date that all filtered values must exceed.
        calling when self.filter_dict is an empty dictionary or if self.filter_dict is None will result removing any filters and filtered_df will mirror original_source_data
        :return:
        """
        if self.filter_dict is not None and isinstance(self.filter_dict, dict):
            if len(self.filter_dict) > 0:
                self._filtered_df = self.original_source_data.sql("select * from self where 0 = 1")
                for detection_group_name, dt_utc in self.filter_dict.items():
                    self.filtered_df.extend(self.original_source_data.filter(
                        (polars.col("detection_group") == detection_group_name) & (
                                polars.col("date_time_utc") > dt_utc)))
                if self.filtered_df.height > 0:
                    self._filtered_last_run_utc_datetime_obj = self.filtered_df.group_by(
                        'detection_group').max().select('date_time_utc').min().item()
                    if DynamicConfig.get_logging_detail_level() >= 11:
                        logging.info(
                            f"Dumping Data for Filtered Data:\n\tSchema: {self.filtered_df.schema}\n\tShape: {self.filtered_df.shape}",
                            extra=self.extra_log_attributes)
                        if DynamicConfig.get_logging_detail_level() >= 12:
                            for row in self.filtered_df.to_dicts():
                                logging.info(f"\t\t{row}", extra=self.extra_log_attributes)
                else:
                    self._filtered_last_run_utc_datetime_obj = None
        self._filtered_last_run_utc_datetime_obj = self.last_run_utc_datetime_obj
        self._filtered_df = self.original_source_data

    def validate_columns(self) -> namedtuple:
        """
        Compares the list of columns in the original_source_data dataframe against the list of columns (order included)
        to the detected_results table.

        :return: ValidateColumns: a namedtuple with fields 'return_code` and `difference_set`
        """
        ValidateColumns = namedtuple("ValidateColumns", ["return_code", "extra_column_set", "missing_columns_set"])
        if self.original_source_data.columns != DetectedResults.__table__.columns.keys():
            return ValidateColumns(return_code=False, extra_column_set=self.original_source_data_columns_as_set - set(
                DetectedResults.__table__.columns.keys()), missing_columns_set=set(
                DetectedResults.__table__.columns.keys()) - self.original_source_data_columns_as_set)
        return ValidateColumns(return_code=True, extra_column_set=None, missing_columns_set=None)

    def truncate_result_set(self):
        """
        Called when needing to truncate the set of columns in the result set to match the columns in the DetectedResults
        table. TODO May need to check column keys before running the select statement because missing keys will throw an uncaught error

        :return:
        """
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Number of columns before truncate: {len(self.original_source_data.columns)}",
                        extra=self.extra_log_attributes)
        self.original_source_data = self.original_source_data.select(DetectedResults.__table__.columns.keys())
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Number of columns after truncate: {len(self.original_source_data.columns)}",
                        extra=self.extra_log_attributes)

    def add_missing_columns(self, missing_columns: Union[set, list]) -> namedtuple:
        """

        :param missing_columns:
        :return:
        """
        AddedColumnResult = namedtuple("AddedColumnResult", ["return_code", "essential_columns_list"])
        list_o_essentials = list()
        list_o_nullables = list()
        for column in missing_columns:
            if not DetectedResults.__table__.columns[column].nullable:
                list_o_essentials.append(column)
            else:
                list_o_nullables.append(polars.lit(None).alias(name=column))
        if list_o_essentials:
            return AddedColumnResult(return_code=False, essential_columns_list=list_o_essentials)
        self.original_source_data = self.original_source_data.with_columns(list_o_nullables)
        return AddedColumnResult(return_code=True, essential_columns_list=None)

    def clean_up_expired_baseline(self) -> bool:
        """
        Determines and removes any already existing matching Baseline Results for a Detection Group created previously
        to replace with the current result set created. This eliminates any baseline result records older than and
        equal to the most recent datetime processed per detection_group.
        :return:
        """
        # iterating over the detection_group and get min date and max date from original_results.
        total_deleted_rows = 0
        for group_by_tuple, detection_group_subdata in self.original_source_data.group_by(
                ["detection_group", "detection_id", "time_aggregation"]):
            delete_end_date = detection_group_subdata.select("date_time_utc").max().item(0, 0)
            if DynamicConfig.get_logging_detail_level() >= 5:
                logging.info(f"Baseline Results will have the following rules applied:\n"
                             f"\tdetection_group == '{group_by_tuple[0]}'"
                             f"\tdate_time_utc <= {delete_end_date}", extra=self.extra_log_attributes)
            try:
                rows_deleted = db.session.query(BaselineResults).filter(
                    BaselineResults.detection_group == group_by_tuple[0],
                    BaselineResults.detection_id == group_by_tuple[1],
                    BaselineResults.time_aggregation == group_by_tuple[2],
                    BaselineResults.date_time_utc <= delete_end_date).delete()
                total_deleted_rows += rows_deleted
                db.session.commit()
            except (DatabaseError, OperationalError, DBAPIError, TimeoutError):
                logger.exception(f"Unable to cleanup for Detection Group {group_by_tuple[0]}",
                                 extra=self.extra_log_attributes)
                db.session.rollback()
                if DynamicConfig.get_logging_detail_level() >= 2:
                    logger.info(f"{total_deleted_rows} records were not cleaned up from baseline_results.",
                                extra=self.extra_log_attributes)
                return False
        if DynamicConfig.get_logging_detail_level() >= 2:
            logger.info(f"{total_deleted_rows} records cleaned up from baseline_results.",
                        extra=self.extra_log_attributes)
        return True

    def filter_data(self, filters, save_name: str):
        setattr(self, save_name,
                self.original_source_data.filter([(polars.col("detection_group") == detection_group) & (
                        polars.col("date_time_utc") > filters.get(detection_group)) for detection_group in
                                                  filters.keys()]))
        if isinstance(getattr(self, save_name), polars.LazyFrame):
            return True
        return False

    def min_val(self, column_name: str) -> Any:
        """
        Returns the minimum/smallest value of all the values identified by the column asked for.

        :param column_name: Name of the column of data to perform the min() method on.
        :return:
        """
        if column_name in self.original_source_data_columns_as_set and self.original_source_data.height>0:
            return self.original_source_data.select(column_name).min().item(0, 0)
        return None

    def max_val(self, column_name: str) -> Any:
        """
        Returns the maximum/largest value of all the values identified by the column asked for.

        :param column_name: Name of the column of data to perform the max() method on.
        :return:
        """
        if column_name in self.original_source_data_columns_as_set and self.original_source_data.height>0:
            return self.original_source_data.select(column_name).max().item(0, 0)
        return None

    @property
    def original_df(self) -> Optional[frame.DataFrame]:
        return self._original_source_data
