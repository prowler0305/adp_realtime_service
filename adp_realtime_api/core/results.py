import logging
from collections import namedtuple
from datetime import datetime
from typing import Union, Optional, Any
from flask import current_app as realtime_service_app
import polars as pl
from polars import DataFrame
from polars.dataframe import frame

from adp_realtime_api import db
from adp_realtime_api.constants import DATETIME_FORMAT
from adp_realtime_api.core import ID_TIME_AGG_FORMATTER, ID_TIME_AGG_EXEC_FORMATTER
from adp_realtime_api.core.connection_def_component import ConnectionDefinitionUtility
from adp_realtime_api.core.detection_def_component import DetectionDefinitionUtility
from adp_realtime_api.database_utils.database_reflection import BaselineResults, DetectedResults
from adp_realtime_api.resources.errors import InternalServerError
from adp_realtime_api.services.database import DatabaseUtility
from dynamic_config import DynamicConfig
from sqlalchemy.exc import DatabaseError, OperationalError, DBAPIError, TimeoutError, ArgumentError, StatementError

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False
handler.setFormatter(logging.Formatter(ID_TIME_AGG_FORMATTER))
logger.addHandler(handler)


class ResultsBase(object):
    def __init__(self, detection: DetectionDefinitionUtility, connection: ConnectionDefinitionUtility,
                 extra_log_attributes: dict):
        self._det_def = detection
        self._conn_def = connection
        self._raw_source_data = None
        self._final_realtime_data = None
        self._filter_dict = None
        self._filtered_last_run_utc_datetime_obj = None
        self._filtered_df = None
        self.extra_log_attributes = extra_log_attributes
        self.__set_formatter()
        self._database_util = DatabaseUtility(detection=self._det_def, connection=self._conn_def,
                                              extra_log_attributes=self.extra_log_attributes)

    @property
    def raw_source_data(self):
        return self._raw_source_data

    @raw_source_data.setter
    def raw_source_data(self, value):
        self._raw_source_data = value

    @property
    def final_realtime_data(self) -> Optional[DataFrame]:
        return self._final_realtime_data

    @final_realtime_data.setter
    def final_realtime_data(self, value):
        self._final_realtime_data = value

    @property
    def database_util(self) -> Optional[DatabaseUtility]:
        return self._database_util

    @property
    def raw_source_data_columns_as_set(self):
        return set(self.raw_source_data.columns)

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

    def raw_source_head(self, num_rows: int):
        """
        Implements and returns back the 'n' number of rows
        :param num_rows: The number of rows of which to extract and return back
        :type num_rows: int
        :return: Implementation specific
        """
        raise NotImplementedError


class ResultsPolars(ResultsBase):
    """
    Subclass of ResultsBase that encapsulates results retrieved and interacted with using the Polars package
    """

    def __init__(self, detection: DetectionDefinitionUtility, connection: ConnectionDefinitionUtility, extra_log_attributes: dict):
        super().__init__(detection, connection, extra_log_attributes=extra_log_attributes)
        self._related_baseline_data = None
        self.build_empty_detected_results()

    @property
    def raw_source_columns(self) -> list[str]:
        """
        Returns a list of column names from the raw source data if present or an empty list object
        :return:
        """
        return list() if self.raw_source_data is None else self.raw_source_data.columns

    @property
    def writable_source_data(self):
        return self.final_realtime_data.to_dicts()

    @property
    def raw_source_shape(self):
        return None if self.raw_source_data is None else self.raw_source_data.shape

    @property
    def row_count(self) -> Optional[int]:
        return 0 if self.raw_source_data is None else self.raw_source_data.height

    @property
    def final_realtime_data_row_count(self) -> Optional[int]:
        return 0 if self.final_realtime_data is None else self.final_realtime_data.height

    @property
    def related_baseline_data(self) -> Optional[DataFrame]:
        return self._related_baseline_data

    @property
    def related_baseline_data_columns(self):
        return list() if self.related_baseline_data is None else self.related_baseline_data.columns

    @property
    def related_baseline_data_shape(self):
        return None if self._related_baseline_data is None else self.related_baseline_data.shape

    @property
    def related_baseline_data_row_count(self) -> int:
        return 0 if self.related_baseline_data_shape is None else self.related_baseline_data.height

    @property
    def filtered_row_count(self) -> Optional[int]:
        return self.row_count if self.filtered_df is None else self.filtered_df.height

    @property
    def filtered_shape(self):
        return None if self.filtered_df is None else self.filtered_df.shape

    @property
    def last_run_utc_datetime_obj(self) -> Optional[datetime]:
        return None if self.raw_source_data is None else self.raw_source_data.group_by(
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

    def raw_source_head(self, num_rows: int):
        """
        Implements and returns back the 'n' number of rows
        :param num_rows: The number of rows of which to extract and return back
        :type num_rows: int
        :return: Implementation specific
        """
        return self.raw_source_data.head(n=num_rows)

    def retrieve(self):
        """
        Using the Database Utility retrieve with session method to enact the wanted instance method to retrieve the
        historical data from the wanted source.
        :return:
        """
        if self.final_realtime_data is None:
            logger.warning(
                f"There was an issue generating an empty final baseline dataframe. Check previous logs for more information",
                extra=self.extra_log_attributes)
            return False
        return self.database_util.retrieve_with_session(self.retrieve_via_polars)

    def retrieve_via_polars(self, *args, **kwargs) -> bool:
        """
        Retrieves data using the `polars:read_database()` function. If execution of sql statement is successful, an
        attribute is set containing the raw source data for the next step of the process.

        :return: True/False
        """
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Executable Statement: {self._det_def.realtime_populated_template}",
                        extra=self.extra_log_attributes)
        schema_overrides = dict(METRIC_VALUE=pl.Float64, EXPECTED_OBSERVATION_COUNT=pl.Float64,
                                EXPECTED_VALUE=pl.Float64, LOWER_BASELINE=pl.Float64, UPPER_BASELINE=pl.Float64,
                                Y=pl.Float64, y=pl.Float64)
        try:
            self.raw_source_data = pl.read_database(self._det_def.realtime_populated_template, *args,
                                                    schema_overrides=schema_overrides, **kwargs).rename(
                lambda column_name: column_name.lower())
        except (OperationalError, DBAPIError, TypeError):
            logger.exception("polars.read_database() threw the following exception:", extra=self.extra_log_attributes)
            return False
        if self.row_count == 0:
            logger.warning(f"Zero records retrieved", extra=self.extra_log_attributes)
            return False
        else:
            if DynamicConfig.get_logging_detail_level() >= 11:
                logger.info(
                    f"Dumping Data for Retrieved Data:\n\tSchema: {self.raw_source_data.schema}\n\tShape: {self.raw_source_shape}",
                    extra=self.extra_log_attributes)
        return True

    def apply_filter(self):
        """
        Method has expectation that the filter_dict is constructed to have the key represent the specific detection_group_name, and the value represents the date that all filtered values must exceed.
        calling when self.filter_dict is an empty dictionary or if self.filter_dict is None will result removing any filters and filtered_df will mirror original_source_data
        :return:
        """
        if self.filter_dict is not None and isinstance(self.filter_dict, dict):
            if len(self.filter_dict) > 0:
                self._filtered_df = self.raw_source_data.sql("select * from self where 0 = 1")
                for detection_group_name, dt_utc in self.filter_dict.items():
                    self.filtered_df.extend(self.raw_source_data.filter(
                        (pl.col("detection_group") == detection_group_name) & (
                                pl.col("date_time_utc") > dt_utc)))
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
        self._filtered_df = self.raw_source_data

    def validate_columns(self, data_attr_name: str) -> namedtuple:
        """
        Compares the list of columns of a dataframe identified by attribute name against the list of columns
        (order included) to the DetectedResults table.

        The attribute name can identify either a getter property of the class that returns the list of columns and the
         columns as a set indirectly, or just the name of an attribute that contains the dataframe in which the list of
         and set of columns will be retrieved directly.

        :param data_attr_name: str
        :return: ValidateColumns: a namedtuple with fields return_code, extra_column_set, and missing_columns_set
        """
        ValidateColumns = namedtuple("ValidateColumns", ["return_code", "extra_column_set", "missing_columns_set"])

        try:
            data_columns = getattr(self, data_attr_name)
        except AttributeError:
            logger.critical(
                msg=f"Requested attribute {data_attr_name} does not exist in class {self.__class__.__name__}",
                extra=self.extra_log_attributes)
            return ValidateColumns(return_code=False, extra_column_set=None, missing_columns_set=None)
        if data_columns is None:
            logger.error(msg=f"Requested attribute {data_columns} is not set. Validation can not proceed.")
            return ValidateColumns(return_code=False, extra_column_set=None, missing_columns_set=None)
        elif isinstance(data_columns, list):
            if len(data_columns) == 0:
                logger.error(msg=f"Requested attribute {data_columns} is an empty list. No source columns to compare")
                return ValidateColumns(return_code=False, extra_column_set=None, missing_columns_set=None)
        elif isinstance(data_columns, DataFrame):
            data_columns = data_columns.columns
        else:
            logger.critical(msg=f"Requested attribute {data_attr_name} is not a usable list or a dataframe.",
                            extra=self.extra_log_attributes)
            return ValidateColumns(return_code=False, extra_column_set=None, missing_columns_set=None)

        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(msg=f"DetectedResults Column list: {DetectedResults.__table__.columns.keys()}",
                        extra=self.extra_log_attributes)

        if self.raw_source_data.columns != DetectedResults.__table__.columns.keys():
            # INFO: See if the attribute given has either a getter or an attr that returns the columns as a set(), if
            #  not then we will have to create the set directly for the return namedtuple attributes.
            try:
                data_columns_as_set = getattr(self, f"{data_attr_name}_as_set")
            except AttributeError:
                # INFO: No property or attribute exists so we need to create the set
                data_columns_as_set = set(data_columns)
            return ValidateColumns(return_code=False, extra_column_set=data_columns_as_set - set(
                DetectedResults.__table__.columns.keys()), missing_columns_set=set(
                DetectedResults.__table__.columns.keys()) - data_columns_as_set)
        return ValidateColumns(return_code=True, extra_column_set=None, missing_columns_set=None)

    def truncate_result_set(self):
        """
        Called when needing to truncate the set of columns in the result set to match the columns in the DetectedResults
        table. TODO May need to check column keys before running the select statement because missing keys will throw an uncaught error

        :return:
        """
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Number of columns before truncate: {len(self.raw_source_data.columns)}",
                        extra=self.extra_log_attributes)

        self.raw_source_data = self.raw_source_data.select(DetectedResults.__table__.columns.keys())

        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Number of columns after truncate: {len(self.raw_source_data.columns)}",
                        extra=self.extra_log_attributes)

    def retrieve_cap(self, cap_type: str) -> namedtuple:
        """
        Retrieves the appropriate minimum or maximum forecast value that needs to be enforced.

        :param self:
        :param cap_type: Indicates the string word that represents the minimum or maximum cap that should be retrieved.
        :return: namedtuple, or throws a custom InternalServerError if a invalid cap_type value is passed.
        """
        retrieve_cap_tuple = namedtuple("retrieve_cap_tuple", ["has_cap", "cap_value"])
        valid_cap_types = ("upper", "lower")
        cap_type = cap_type.lower()
        if cap_type not in valid_cap_types:
            logger.error(f"Invalid value for '{cap_type}' option given. Valid values are {valid_cap_types}",
                         extra=self.extra_log_attributes)
            raise InternalServerError
        cap_value = getattr(self._det_def, f"realtime_current_time_agg_{cap_type}_cap",
                            getattr(self._det_def, f"realtime_parameters_{cap_type}_cap",
                                    getattr(self._det_def, f"detection_parameters_{cap_type}_cap", None)))
        if cap_value is not None:
            return retrieve_cap_tuple(True, float(cap_value))
        return retrieve_cap_tuple(False, None)

    def enforce_limits(self, data_attr_name: str):
        """
        For a given attribute in this class that contains a Dataframe retrieve the definitions upper and lower caps and
        evaluate and enforce the dataframes upper, lower, and expected values to be within those caps.

        :param data_attr_name: The name of a direct attribute or property that returns a polars dataframe
        :return: Raises an exception if can't be accomplished.
        """
        limit_list = ["lower", "upper"]
        for limit in limit_list:
            limit_tup = self.retrieve_cap(limit)
            if limit_tup.has_cap:
                try:
                    if limit == 'lower':
                        setattr(self, data_attr_name, getattr(self, data_attr_name).with_columns(
                            [pl.when(pl.col(f'yhat_{limit}') < limit_tup.cap_value).then(limit_tup.cap_value).otherwise(
                                pl.col(f'yhat{limit}')).alias(f'yhat_{limit}'),
                             pl.when(pl.col('yhat') < limit_tup.cap_value).then(limit_tup.cap_value).otherwise(
                                 pl.col('yhat')).alias('yhat'),
                             pl.when(pl.col('yhat_upper') < limit_tup.cap_value).then(limit_tup.cap_value).otherwise(
                                 pl.col('yhat_upper')).alias('yhat_upper')]))

                    elif limit == 'upper':
                        setattr(self, data_attr_name, getattr(self, data_attr_name).with_columns(
                            [pl.when(pl.col(f'yhat_{limit}') > limit_tup.cap_value).then(limit_tup.cap_value).otherwise(
                                pl.col(f'yhat{limit}')).alias(f'yhat_{limit}'),
                             pl.when(pl.col('yhat') > limit_tup.cap_value).then(limit_tup.cap_value).otherwise(
                                 pl.col('yhat')).alias('yhat'),
                             pl.when(pl.col('yhat_lower') > limit_tup.cap_value).then(limit_tup.cap_value).otherwise(
                                 pl.col('yhat_lower')).alias('yhat_lower')]))

                except AttributeError:
                    logger.exception(
                        f"Enforcement failed due to attribute by name '{data_attr_name}' does not exist in class {self.__class__.__name__}.")
                    raise InternalServerError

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
                list_o_nullables.append(pl.lit(None).alias(name=column))
        if list_o_essentials:
            return AddedColumnResult(return_code=False, essential_columns_list=list_o_essentials)
        self.raw_source_data = self.raw_source_data.with_columns(list_o_nullables)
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
        for group_by_tuple, detection_group_subdata in self.raw_source_data.group_by(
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
                self.raw_source_data.filter([(pl.col("detection_group") == detection_group) & (
                        pl.col("date_time_utc") > filters.get(detection_group)) for detection_group in
                                                  filters.keys()]))
        if isinstance(getattr(self, save_name), pl.LazyFrame):
            return True
        return False

    def min_val(self, column_name: str) -> Any:
        """
        Returns the minimum/smallest value of all the values identified by the column asked for.

        :param column_name: Name of the column of data to perform the min() method on.
        :return:
        """
        if column_name in self.raw_source_data_columns_as_set and self.raw_source_data.height > 0:
            return self.raw_source_data.select(column_name).min().item(0, 0)
        return None

    def max_val(self, column_name: str) -> Any:
        """
        Returns the maximum/largest value of all the values identified by the column asked for.

        :param column_name: Name of the column of data to perform the max() method on.
        :return:
        """
        if column_name in self.raw_source_data_columns_as_set and self.raw_source_data.height > 0:
            return self.raw_source_data.select(column_name).max().item(0, 0)
        return None

    def build_empty_detected_results(self) -> bool:
        """
        Query the platforms BaselineResults table and setup a final dataframe that reflects the polars dataframe required
        ensuring the column and datatypes between database and polars dataframe coincide.
        :return:
        """
        exec_sql = "SELECT * FROM DETECTED_RESULTS WHERE rownum <=1"
        try:
            schema_overrides = dict(EXPECTED_OBSERVATION_COUNT=pl.Float64, EXPECTED_VALUE=pl.Float64,
                                    LOWER_BASELINE=pl.Float64, UPPER_BASELINE=pl.Float64)
            self.final_realtime_data = pl.read_database(exec_sql, db.engine, schema_overrides=schema_overrides).rename(
                lambda column_name: column_name.lower()).clear()
        except (OperationalError, TypeError, DBAPIError):
            logger.exception("Polars read_database threw the following exception: ", extra=self.extra_log_attributes)
            return False
        return True

    def retrieve_related_bl_results(self) -> bool:
        """
        Retrieve and populate the _related_baseline_results_obj attribute
        :return: Bool indicating if method successful
        """
        bl_results = []
        return_code = False
        if self.row_count > 0:
            try:
                bl_query = db.session.query(BaselineResults).filter(
                    BaselineResults.detection_id == self._det_def.detection_id,
                    BaselineResults.time_aggregation == self._det_def.time_aggregation,
                    BaselineResults.date_time_utc >= self.min_val('date_time_utc'),
                    BaselineResults.date_time_utc <= self.max_val('date_time_utc')).order_by(
                    BaselineResults.detection_group, BaselineResults.date_time_utc)
                if DynamicConfig.get_logging_detail_level() >= 5:
                    logger.info(
                        f"Sql Statement to retrieve Baseline Results: "
                        f"{str(bl_query.statement.compile(compile_kwargs={'literal_binds': True}))}",
                        extra=self.extra_log_attributes)
                bl_results = bl_query.all()
            except (
                    OperationalError, ArgumentError, TypeError, DatabaseError, DBAPIError, StatementError):
                logger.exception(msg="Error retrieving related baseline results", extra=self.extra_log_attributes)
            if len(bl_results) > 0:
                if DynamicConfig.get_logging_detail_level() >= 5:
                    logger.info(f"Vars of record 0:", extra=self.extra_log_attributes)
                    logger.info(
                        f"Baseline_data available for data between {self.min_val('date_time_utc')} "
                        f"and {self.max_val('date_time_utc')} contained {len(bl_results)} records.",
                        extra=self.extra_log_attributes)
                    for k, v in vars(bl_results[0]).items():
                        logger.info(f"\t{k}:{v}", extra=self.extra_log_attributes)

                self._related_baseline_data = pl.DataFrame(
                    [vars(row) for row in bl_results]).rename(lambda column_name: column_name.lower()).drop(
                    ["_sa_instance_state"])
                return_code = True
            else:
                if DynamicConfig.get_logging_detail_level() >= 5:
                    logger.info(
                        f"No baseline_data available for data between {self.min_val('date_time_utc')} and {self.max_val('date_time_utc')}",
                        extra=self.extra_log_attributes)
        else:
            logger.warning(f"No realtime records retrieved so no baseline records will be retrieved",
                           extra=self.extra_log_attributes)
        return return_code

    def join_rt_with_baseline(self) -> bool:
        """
        Method will join realtime with baseline
        :return:
        """
        if self.related_baseline_data_row_count is None or self.related_baseline_data_row_count == 0:
            logger.error(
                msg="No baseline results available. Need to wait for new baseline results to be generated",
                extra=self.extra_log_attributes)
            return False
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Columns in rt: {self.raw_source_columns}", extra=self.extra_log_attributes)
            logger.info(f"Columns in bl: {self.related_baseline_data_columns}", extra=self.extra_log_attributes)
        ctx = pl.SQLContext().register_many({"rt": self.raw_source_data, "bl": self.related_baseline_data})
        sql_join_statement = """
            SELECT rt.time_aggregation
                  ,rt.date_time_utc
                  ,rt.detection_id
                  ,rt.detection_group
                  ,bl.uscc_ci_name
                  ,rt.detection_period_group
                  ,bl.date_time
                  ,rt.observation_count
                  ,bl.expected_observation_count
                  ,rt.metric_value
                  ,bl.expected_value
                  ,bl.lower_baseline lower_threshold
                  ,bl.upper_baseline upper_threshold
                  ,bl.period_group_count
                  ,bl.days_in_baseline
                  ,CASE 
                    WHEN rt.metric_value < bl.lower_baseline
                        THEN 1
                    WHEN rt.metric_value > bl.upper_baseline
                        THEN 1
                    ELSE 0
                    END final_anomaly
                  ,bl.meta_data_json
                  ,0  published_flag
                  ,rt.transition_date realtime_transition_date
                  ,rt.rec_create_date
                  ,bl.detection_name
            FROM rt INNER JOIN bl ON
            rt.detection_group = bl.detection_group AND
            rt.date_time_utc = bl.date_time_utc
            ORDER BY rt.detection_group
                ,rt.date_time_utc
            """
        self.final_realtime_data = ctx.execute(sql_join_statement, eager=True)
        if self.final_realtime_data.shape[0] == 0:
            if DynamicConfig.get_logging_detail_level() >= 3:
                logger.info(
                    msg=f"The join of realtime results having {self.row_count} records and baseline results having {self.related_baseline_data_row_count} records returned no records.",
                    extra=self.extra_log_attributes)
            if DynamicConfig.get_logging_detail_level() >= 5:
                logger.info(
                    msg=f"The join of realtime results having {self.results_df.group_by('detection_group').count()} and baseline results having {self.related_bl_df.group_by('detection_group').count()} records returned no records.",
                    extra=self.extra_log_attributes)
            if DynamicConfig.get_logging_detail_level() >= 7:
                logger.info(
                    msg=f"First 25 rows of results: \n {self.results_df.select(['detection_id', 'detection_group', 'date_time_utc', 'metric_value']).sort(['detection_group', 'date_time_utc']).head(25)}\nFirst 25 rows of baseline: \n {self.related_bl_df.select(['detection_group', 'date_time_utc', 'lower_baseline', 'upper_baseline']).sort(['detection_group', 'date_time_utc']).head(25)})",
                    extra=self.extra_log_attributes)
            return False
        return True
