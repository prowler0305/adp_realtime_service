import logging
import os
from collections import namedtuple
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

    db_engine = create_engine(**create_engine_dict)
    g.scoped_session = scoped_session(sessionmaker(bind=db_engine))


class DatabaseUtility(object):
    def __init__(self, detection: DetectionDefinitionUtility, connection: ConnectionDefinitionUtility, extra_log_attributes: dict = None):
        self._detection: DetectionDefinitionUtility = detection
        self._connection: ConnectionDefinitionUtility = connection
        self._error_flag: bool = False
        self._last_err_obj = None
        self._results_obj: Optional[ResultsPolars] = None
        self._measurements_enabled = DynamicConfig.config_map_tuple.config_map_dict.get("MEASUREMENT_DETAIL")
        self._measurement_config = dict()
        # self._adp_measurements_svc = services.get("ADPB", config=self._measurement_config)
        self._extra_log_attributes = self.__set_formatter(extra_log_attributes)
        set_scoped_session(connection_string=self._connection.connection_string,
                           connection_args=self._connection.conn_type_parameters_json.get("connect_args"))

    @property
    def det_def(self) -> DetectionDefinitionUtility:
        return self._detection

    @property
    def conn_def(self) -> ConnectionDefinitionUtility:
        return self._connection

    @property
    def results_obj(self) -> Optional[ResultsPolars]:
        return self._results_obj

    def retrieve_via_polars(self, sql_statement: str = None) -> bool:
        """
        Retrieves data using the `polars:read_database()` function. If execution of sql statement is successful, a `Results() object`
        is created and accessible via the `@property results_obj`.
        :param sql_statement: SQL Statement to be executed
        :return:
        """
        exec_sql = sql_statement if sql_statement is not None else self._detection.realtime_populated_template
        if DynamicConfig.get_logging_detail_level() >= 5:
            logger.info(f"Executable Statement: {exec_sql}", extra=self._extra_log_attributes)
        with g.scoped_session() as db_session:
            df = pl.read_database(exec_sql, db_session).rename(lambda column_name: column_name.lower())
        self._results_obj = ResultsPolars(extra_log_attributes=self._extra_log_attributes)
        self._results_obj.original_source_data = df
        return True

    def write_out_results(self, writable_data=None) -> bool:
        """
        Writes out a set of results to the platforms Results table
        :param writable_data: Retrieves a writable set of results from the associated :class:Results() object property `writable_source_data`.
         Can be override to use a set of results that can be used by the Sqlalchemy.engine.execute() method.
        :return: True/False
        """
        if writable_data is None:
            writable_data = self.results_obj.writable_source_data
        try:
            if len(writable_data) > 0:
                with db.engine.connect() as connection:
                    connection.execute(DetectedResults.__table__.insert(), writable_data)
                    connection.commit()
                return True
            if DynamicConfig.get_logging_detail_level() >= 5:
                logger.info(f"No data to write, all results are duplicates.", extra=self._extra_log_attributes)
        except (OperationalError, DBAPIError, IntegrityError, TypeError, DatabaseError):
            logger.exception(msg="", extra=self._extra_log_attributes)
        return False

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
        return dict(detection_id=self._detection.detection_id, time_aggregation=self._detection.time_aggregation)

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
            logger.exception(msg=f"Error retrieval max dates for all existing DetectedResults failed.", extra=self.extra_log_attributes())
        return None
