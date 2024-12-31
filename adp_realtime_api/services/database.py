import json
import logging
import os
from collections import namedtuple
from types import MappingProxyType
from typing import Union, Optional

import polars as pl
from sqlalchemy import create_engine, func, and_
from sqlalchemy.exc import OperationalError, DBAPIError, IntegrityError, DatabaseError
from sqlalchemy.orm import scoped_session, sessionmaker
from flask import current_app as realtime_service_app, g

from adp_realtime_api import db
from adp_realtime_api.core import ID_TIME_AGG_FORMATTER, ID_TIME_AGG_EXEC_FORMATTER
from adp_realtime_api.core.connection_def_component import ConnectionDefinitionUtility
from adp_realtime_api.core.detection_def_component import DetectionDefinitionUtility
from adp_realtime_api.core.kafka_publisher import KafkaPublisherUtility
from adp_realtime_api.core.results import ResultsPolars
from adp_realtime_api.database_utils.database_reflection import BaselineResults
from adp_realtime_api.exceptions import WriteAttributeError
from adp_realtime_api.services.api_service import ApiServices

from adp_realtime_api.database_utils.database_reflection import DetectedResults
from dynamic_config import DynamicConfig
# from uscc_measurement_capture.factory.measurement import services
# import polars as pl

source_data_tuple = namedtuple("SourceDataRetrieval",
                               ["num_rows", "fetch_duration", "retrieve_success"])

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False
handler.setFormatter(logging.Formatter(ID_TIME_AGG_FORMATTER))
logger.addHandler(handler)


def set_scoped_session(connection_string: str, connection_args: dict = None):
    """
    Using sqlalchemy create a scoped session object via the sqlalchemy engine object created from a fully qualified
    connection string passed.
    :param connection_args: Dictionary of connection arguments to be passed to sqlalchemy.create_engine()
    :param connection_string: Fully qualified connection string
    :return: Sets the session attribute in the Flask globals object (i.e. g)
    """
    if DynamicConfig.get_logging_detail_level() >= 5:
        realtime_service_app.logger.info(f"Connection string: {connection_string} | Connection args: {connection_args}")
    create_engine_dict = dict(url=connection_string)
    if connection_args is not None:
        create_engine_dict["connection_args"] = connection_args
    if realtime_service_app.config.get("POOL_LOGGING_LEVEL", "INFO") == "DEBUG":
        create_engine_dict["echo"] = True
        create_engine_dict["echo_pool"] = "debug"

    if os.environ.get("app_env") == "config.LocalConfig" and connection_args is not None:
        connection_args.pop("ca_cert")
    if DynamicConfig.get_logging_detail_level() >= 6:
        realtime_service_app.logger.info(f"create_engine_dict:= {json.dumps(create_engine_dict,indent=2)}")
    db_engine = create_engine(**create_engine_dict)
    g.scoped_session = scoped_session(sessionmaker(bind=db_engine))


class DatabaseUtility(object):
    def __init__(self, detection: DetectionDefinitionUtility, connection: ConnectionDefinitionUtility, extra_log_attributes: dict = None):
        self._detection: DetectionDefinitionUtility = detection
        self._connection: ConnectionDefinitionUtility = connection
        self._error_flag: bool = False
        self._last_err_obj = None
        self._results_obj: Optional[ResultsPolars] = None
        self._related_baseline_results_obj: Optional[ResultsPolars] = None
        self._detected_results_obj: Optional[ResultsPolars] = None
        self._measurements_enabled = DynamicConfig.config_map_tuple.config_map_dict.get("MEASUREMENT_DETAIL")
        self._measurement_config = dict()
        # self._adp_measurements_svc = services.get("ADPB", config=self._measurement_config)
        self._extra_log_attributes = self.__set_formatter(extra_log_attributes)
        set_scoped_session(connection_string=self._connection.connection_string,
                           connection_args=self._connection.conn_type_parameters_json.get("connect_args"))

    @property
    def extra_log_attributes(self):
        return self._extra_log_attributes

    @property
    def det_def(self) -> DetectionDefinitionUtility:
        return self._detection

    @property
    def conn_def(self) -> ConnectionDefinitionUtility:
        return self._connection

    @property
    def results_obj(self) -> Optional[ResultsPolars]:
        return self._results_obj

    @property
    def results_df(self) -> Union[pl.DataFrame, pl.LazyFrame, None]:
        return self._results_obj.original_source_data

    @property
    def related_baseline_results_obj(self) -> Optional[ResultsPolars]:
        return self._related_baseline_results_obj

    @property
    def related_bl_df(self) -> Union[pl.DataFrame, pl.LazyFrame, None]:
        return self._related_baseline_results_obj.original_source_data

    @property
    def detected_results_obj(self) -> Optional[ResultsPolars]:
        return self._detected_results_obj

    @property
    def detected_results_df(self) -> Union[pl.DataFrame, pl.LazyFrame, None]:
        return self._detected_results_obj.original_source_data

    def retrieve_via_polars(self, sql_statement: str = None) -> bool:
        """
        Retrieves data using the `polars:read_database()` function. If execution of sql statement is successful, a `Results() object`
        is created and accessible via the `@property results_obj`.
        :param sql_statement: SQL Statement to be executed
        :return:
        """
        exec_sql = sql_statement if sql_statement is not None else self._detection.realtime_populated_template
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Executable Statement: {exec_sql}", extra=self.extra_log_attributes)
        with g.scoped_session() as db_session:
            df = pl.read_database(exec_sql, db_session).rename(lambda column_name: column_name.lower())
        self._results_obj = ResultsPolars(extra_log_attributes=self.extra_log_attributes)
        self._results_obj.original_source_data = df
        return True

    def write_out_results(self, writable_data=None) -> bool:
        """
        Writes out a set of results to the platforms Results table
        :param writable_data: Retrieves a writable set of results from the associated :class:Results() object property `writable_source_data`.
         Can be override to use a set of results that can be used by the Sqlalchemy.engine.execute() method.
        :return: True/False
        """
        b_write_success = False
        if writable_data is None:
            writable_data = self.results_obj.writable_source_data
        try:
            if len(writable_data) > 0:
                with db.engine.connect() as connection:
                    connection.execute(DetectedResults.__table__.insert(), writable_data)
                    connection.commit()
                b_write_success = True
            if DynamicConfig.get_logging_detail_level() >= 5:
                logger.info(f"No data to write, all results are duplicates.", extra=self.extra_log_attributes)
        except (OperationalError, DBAPIError, IntegrityError, TypeError, DatabaseError):
            logger.exception(msg="", extra=self.extra_log_attributes)
        if b_write_success:
            self.publish_to_kafka(writable_data)
        return b_write_success

    def publish_to_kafka(self,writable_data:list) -> bool:
        """
        Stub method to be populated in later phase
        :param writable_data:
        :return:
        """
        kafka_util = KafkaPublisherUtility(self.det_def, self.conn_def, self.extra_log_attributes)
        return kafka_util.publish()

    def __set_formatter(self, extra_log_attributes: dict) -> dict:
        """
        Updates the log handlers formatter to include the execution_key if the dictionary contains the `execution_key`.
        If not then returns a dict of just detection_id and time_aggregation to be used for logging.
        :param extra_log_attributes:
        :return: dict of logging values to be used
        """
        if extra_log_attributes is not None and "execution_key" in extra_log_attributes.keys():
            handler.setFormatter(logging.Formatter(ID_TIME_AGG_EXEC_FORMATTER))
            return extra_log_attributes
        return dict(detection_id=self.det_def.detection_id, time_aggregation=self.det_def.time_aggregation)

    def detected_results_max_dates(self) -> Optional[dict]:
        """
        
        :return: Dict of detection_groups and their max date_times
        """
        try:
            return dict(db.session.query(DetectedResults.detection_group,
                                         func.max(
                                             DetectedResults.date_time_utc).label(
                                             "max_date")).filter(
                and_(DetectedResults.time_aggregation == self.det_def.time_aggregation,
                     DetectedResults.detection_id == self.det_def.detection_id,
                     DetectedResults.date_time_utc >= self.det_def.realtime_current_time_agg_last_run_utc_datetime_obj)).group_by(
                DetectedResults.detection_group).all())

        except DatabaseError:
            logger.exception(msg=f"Error retrieval max dates for all existing DetectedResults failed.", extra=self.extra_log_attributes)
        return None

    def retrieve_related_bl_results(self) -> bool:
        """
        Retrieve and populate the _related_baseline_results_obj attribute
        :return: Bool indicating if method successful
        """
        bl_results=[]
        try:
            bl_results = db.session.query(BaselineResults).filter(BaselineResults.detection_id == self.det_def.detection_id,
                                                                  BaselineResults.time_aggregation == self.det_def.time_aggregation,
                                                                  BaselineResults.date_time_utc >= self.results_obj.min_val('date_time_utc'),
                                                                  BaselineResults.date_time_utc <= self.results_obj.max_val('date_time_utc')).order_by(
                                                            BaselineResults.detection_group,BaselineResults.date_time_utc).all()
        except (OperationalError, DBAPIError, IntegrityError, TypeError, DatabaseError):
            logger.exception(msg="", extra=self.extra_log_attributes)
            return False
        if len(bl_results)>0:
            if DynamicConfig.get_logging_detail_level() >= 5:
                logger.info(f"Vars of record 0:", extra=self.extra_log_attributes)
                logger.info(f"Baseline_data available for data between {self.results_obj.min_val('date_time_utc')} and {self.results_obj.max_val('date_time_utc')} contained {len(bl_results)} records.", extra=self.extra_log_attributes)
                for k,v in vars(bl_results[0]).items():
                    logger.info(f"\t{k}:{v}", extra=self.extra_log_attributes)

            self._related_baseline_results_obj = ResultsPolars(extra_log_attributes=self.extra_log_attributes)
            self._related_baseline_results_obj.original_source_data = pl.DataFrame([vars(row) for row in bl_results]).rename(lambda column_name: column_name.lower()).drop(["_sa_instance_state"])
            return True
        if DynamicConfig.get_logging_detail_level() >= 5:
                logger.info(f"No baseline_data available for data between {self.results_obj.min_val('date_time_utc')} and {self.results_obj.max_val('date_time_utc')}", extra=self.extra_log_attributes)

        return False

    def join_rt_with_baseline(self) -> bool:
        """
        Method will join realtime with baseline
        :return:
        """
        if self.related_baseline_results_obj.row_count is None or self.related_baseline_results_obj.row_count == 0:
            logger.error(msg="No baseline results available. You may need to wait for new baseline results to be generated", extra=self.extra_log_attributes)
            return False
        if DynamicConfig.get_logging_detail_level() >= 5:
                logger.info(f"Columns in rt: {self.results_df.columns}", extra=self.extra_log_attributes)
                logger.info(f"Columns in bl: {self.related_bl_df.columns}", extra=self.extra_log_attributes)
        ctx = pl.SQLContext().register_many({"rt": self.results_df, "bl": self.related_bl_df})

        sql_join_statement="""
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
              ,0 AS published_flag
              ,rt.transition_date realtime_transition_date
              ,rt.rec_create_date
              ,bl.detection_name
        FROM rt inner join bl on
        rt.detection_group = bl.detection_group and
        rt.date_time_utc = bl.date_time_utc
        ORDER BY rt.detection_group
            ,rt.date_time_utc
        """
        detected_results = ctx.execute(sql_join_statement,eager=True)
        if detected_results.shape[0]>0:
            self._detected_results_obj = ResultsPolars(extra_log_attributes=self.extra_log_attributes)
            self._detected_results_obj.original_source_data = detected_results
            return True
        if DynamicConfig.get_logging_detail_level() >= 3:
            logger.info(msg=f"The join of realtime results having {self.results_obj.row_count} records and baseline results having {self.related_baseline_results_obj.row_count} records returned no records.", extra=self.extra_log_attributes)
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(msg=f"The join of realtime results having {self.results_df.group_by('detection_group').count()} and baseline results having {self.related_bl_df.group_by('detection_group').count()} records returned no records.", extra=self.extra_log_attributes)
        if DynamicConfig.get_logging_detail_level() >= 7:
            logger.info(msg=f"First 5 rows of results: \n {self.results_df.head(5)}\nFirst 5 rows of baseline: \n {self.related_bl_df.head(5)})", extra=self.extra_log_attributes)
            logger.info(msg=f"Structure and tail of detected_results: \n {detected_results}", extra=self.extra_log_attributes)

        return False
