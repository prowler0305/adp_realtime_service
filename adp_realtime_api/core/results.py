import logging
from collections import namedtuple
from datetime import datetime
from typing import Union, Optional, Any, TYPE_CHECKING
from flask import current_app as realtime_service_app
import polars
from polars.dataframe import frame

from adp_realtime_api import db
from adp_realtime_api.constants import DATETIME_FORMAT
from adp_realtime_api.core import ID_TIME_AGG_FORMATTER, ID_TIME_AGG_EXEC_FORMATTER
from adp_realtime_api.database_utils.database_reflection import BaselineResults, DetectedResults
from dynamic_config import DynamicConfig
from sqlalchemy.exc import DatabaseError, OperationalError, DBAPIError, TimeoutError, IntegrityError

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
    def original_source_shape(self):
        return self.original_source_data.shape

    @property
    def filtered_shape(self):
        return self.filtered_source_data.shape

    @property
    def last_run_utc_datetime_obj(self) -> datetime:
        return self.original_source_data.group_by('detection_group').max().select('date_time_utc').min().item()

    @property
    def last_run_utc_str_format(self) -> str:
        return self.last_run_utc_datetime_obj.strftime(DATETIME_FORMAT)

    @property
    def filtered_last_run_utc_str_format(self) -> str:
        if hasattr(self, "filtered_last_run_utc_datetime_obj"):
            return self.filtered_last_run_utc_datetime_obj.strftime(DATETIME_FORMAT)
        return self.last_run_utc_str_format

    @property
    def filter_dict(self) -> Optional[dict]:
        return self._filter_dict

    @filter_dict.setter
    def filter_dict(self, value: dict):
        if not isinstance(value, dict):
            raise TypeError
        self._filter_dict = value

    @property
    def filtered_source_data(self) -> Optional[frame.DataFrame]:
        if self.filter_dict is not None and isinstance(self.filter_dict, dict):
            if len(self.filter_dict) > 0:
                filtered_df = self.original_source_data.sql("select * from self where 0 = 1")
                for detection_group_name, dt_utc in self.filter_dict.items():
                    filtered_df.extend(self.original_source_data.filter(
                        (polars.col("detection_group") == detection_group_name) & (
                                    polars.col("date_time_utc") > dt_utc)))

                if filtered_df.shape[0] > 0:
                    setattr(self, "filtered_last_run_utc_datetime_obj",
                            filtered_df.group_by('detection_group').max().select('date_time_utc').min().item())
                return filtered_df
            else:
                return self.original_source_data
        return None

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

    def validate_columns(self) -> namedtuple:
        """
        Compares the list of columns in the original_source_data dataframe against the list of columns (order included)
        to the BaselineResults table.

        :return: ValidateColumns: a namedtuple with fields 'return_code` and `difference_set`
        """
        ValidateColumns = namedtuple("ValidateColumns", ["return_code", "extra_column_set", "missing_columns_set"])
        if self.original_source_data.columns != BaselineResults.__table__.columns.keys():
            return ValidateColumns(return_code=False, extra_column_set=self.original_source_data_columns_as_set - set(
                BaselineResults.__table__.columns.keys()), missing_columns_set=set(BaselineResults.__table__.columns.keys()) - self.original_source_data_columns_as_set)
        return ValidateColumns(return_code=True, extra_column_set=None, missing_columns_set=None)

    def truncate_result_set(self):
        """
        Called when needing to truncate the set of columns in the result set to match the columns in the BaselineResults
        table.
        :return:
        """
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Number of columns before truncate: {len(self.original_source_data.columns)}", extra=self.extra_log_attributes)
        self.original_source_data = self.original_source_data.select(BaselineResults.__table__.columns.keys())
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Number of columns after truncate: {len(self.original_source_data.columns)}", extra=self.extra_log_attributes)

    def add_missing_columns(self, missing_columns: Union[set, list]) -> namedtuple:
        """

        :param missing_columns:
        :return:
        """
        AddedColumnResult = namedtuple("AddedColumnResult", ["return_code", "essential_columns_list"])
        list_o_essentials = list()
        list_o_nullables = list()
        for column in missing_columns:
            if not BaselineResults.__table__.columns[column].nullable:
                list_o_essentials.append(column)
            else:
                list_o_nullables.append(polars.lit(None).alias(name=column))
        if list_o_essentials:
            return AddedColumnResult(return_code=False, essential_columns_list=list_o_essentials)
        self.original_source_data = self.original_source_data.with_columns(list_o_nullables)
        return AddedColumnResult(return_code=True, essential_columns_list=None)

    def clean_up_expired(self) -> bool:
        """
        Determines and removes any already existing matching Baseline Results for a Detection Group created previously
        to replace with the current result set created.
        :return:
        """
        # iterating over the detection_group and get min date and max date from original_results.
        do_delete = True
        for group_by_tuple, detection_group_subdata in self.original_source_data.group_by(["detection_group", "detection_id", "time_aggregation"]):
            delete_start_date = detection_group_subdata.select("date_time_utc").min().item(0, 0)
            delete_end_date = detection_group_subdata.select("date_time_utc").max().item(0, 0)
            try:
                db.session.query(BaselineResults).filter(BaselineResults.detection_group == group_by_tuple[0],
                                                         BaselineResults.detection_id == group_by_tuple[1],
                                                         BaselineResults.time_aggregation == group_by_tuple[2],
                                                         BaselineResults.date_time_utc >= delete_start_date,
                                                         BaselineResults.date_time_utc <= delete_end_date).delete()
            except (DatabaseError, OperationalError, DBAPIError, TimeoutError):
                logger.exception(f"Unable to cleanup for Detection Group {group_by_tuple[0]}", extra=self.extra_log_attributes)
                do_delete = False
            # for the detection id and time aggregation where the date_time_utc is >= min_date and <= max_date
            #   delete from the baseline_results table the matching records.
        if do_delete:
            db.session.commit()
        else:
            db.session.rollback()

        return do_delete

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
        if column_name in self.original_source_data_columns_as_set:
            return self.original_source_data.select(column_name).min().item(0, 0)

    def max_val(self, column_name: str) -> Any:
        """
        Returns the maximum/largest value of all the values identified by the column asked for.

        :param column_name: Name of the column of data to perform the max() method on.
        :return:
        """
        if column_name in self.original_source_data_columns_as_set:
            return self.original_source_data.select(column_name).max().item(0, 0)
