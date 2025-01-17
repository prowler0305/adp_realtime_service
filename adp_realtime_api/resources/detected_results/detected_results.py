import json
import logging
import secrets
from string import ascii_uppercase, digits, ascii_lowercase
from typing import Optional

from flask import Response, jsonify, current_app as realtime_service_app, request, make_response
from flask_restful import Resource
from sqlalchemy import desc

from adp_realtime_api.core import ID_TIME_AGG_EXEC_FORMATTER
from adp_realtime_api.core.connection_def_component import ConnectionDefinitionUtility
from adp_realtime_api.core.detection_def_component import DetectionDefinitionUtility
from adp_realtime_api.database_utils.database_reflection import DetectedResults
from adp_realtime_api.models import db
from adp_realtime_api.resources.detected_results.schemas.detected_results import DetectedResultsSchema, \
    DetectedResultsPaginationSchema, RealtimeResultPostSchema
from adp_realtime_api.resources.errors import InternalServerError, MissingConfigurationError
from adp_realtime_api.services.api_service import ApiServices
from adp_realtime_api.services.data_processing import ProcessData
from dynamic_config import DynamicConfig

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False


class AdpDetectedResults(Resource):
    """
    Contains methods around interacting with the anomaly detected results table.
    """

    def __init__(self):
        self.api_service = ApiServices()
        self._detection_definition_inst = None
        self._connection_definition_inst = None
        self.extra_log_attributes = dict(detection_id=None, time_aggregation=None, execution_key=None)
        self.execution_key = ''.join(secrets.choice(ascii_uppercase + digits + ascii_lowercase) for _ in
                                     range(realtime_service_app.config.get("EXECUTION_KEY_LENGTH")))

    @property
    def det_def(self) -> Optional[DetectionDefinitionUtility]:
        return self._detection_definition_inst

    @property
    def conn_def(self) -> Optional[ConnectionDefinitionUtility]:
        return self._connection_definition_inst

    def get(self) -> Response:
        """
        Retrieve a Detected anomaly result by the primary key (id).
        return: JSON object of fields
        """
        schema = DetectedResultsSchema()
        request_params = schema.load(data=request.args)
        baked_query = db.session.query(DetectedResults)
        if len(request_params) > 0:
            query_filters = list()
            for k, v in request_params.items():
                if k in ["verbose", "internal_only", "sort_descending"]:
                    continue
                elif k == 'start_time':
                    query_filters.append(DetectedResults.date_time_utc >= v)
                elif k == 'end_time':
                    query_filters.append(DetectedResults.date_time_utc <= v)
                elif '_regex' in k:
                    query_filters.append(
                        getattr(DetectedResults, k.replace("_regex", "")).regexp_match(pattern=v, flags="i"))
                elif k in ["detection_group", "detection_name"]:
                    query_filters.append(getattr(DetectedResults, k).ilike(v))
                elif k == 'anomalies_only':
                    query_filters.append(getattr(DetectedResults, "final_anomaly") == 1)
                else:
                    query_filters.append(getattr(DetectedResults, k) == v)
            if request_params.get("sort_descending"):
                baked_query = baked_query.filter(*query_filters).order_by(desc(DetectedResults.date_time_utc))
            else:
                baked_query = baked_query.filter(*query_filters).order_by(DetectedResults.date_time_utc)

        detection_results = baked_query.paginate()
        return jsonify(DetectedResultsPaginationSchema().dump(detection_results))

    def post(self) -> Response:
        """
        Creates for a detection_id and a time_aggregation value the anomalous definitions results.
        :return: Flask Response object
        """

        schema = RealtimeResultPostSchema()
        request_data = request.get_json()
        if request_data is None:
            request_params = schema.load(data=request.form)
        else:
            request_params = schema.load(data=request_data)
        definition_api_tuple = self.api_service.get_definition_data(
            url=f"{realtime_service_app.config.get('CONFIG_SERVICE_URL')}/detection/{request_params.get('detection_id')}/{request_params.get('time_aggregation')}")
        if not definition_api_tuple.return_code and definition_api_tuple.api_resp is None:
            raise InternalServerError
        elif not definition_api_tuple.return_code:
            # INFO: Config service was reachable but got a non 200 from API so forward content from that Response back.
            response = make_response(definition_api_tuple.api_resp.content)
            response.status_code = definition_api_tuple.api_resp.status_code
            return response

        # At this point we have valid input arguments in which now we can use the custom module logger from here on out
        # that adds in the specific ID and time agg that is being processed with.
        handler.setFormatter(logging.Formatter(ID_TIME_AGG_EXEC_FORMATTER))
        logger.addHandler(handler)
        self.extra_log_attributes.update(dict(detection_id=request_params.get("detection_id"),
                                              time_aggregation=request_params.get("time_aggregation"),
                                              execution_key=self.execution_key))
        logger.info("Start of realtime results processing.", extra=self.extra_log_attributes)

        self._detection_definition_inst = DetectionDefinitionUtility(definition_api_tuple.resp_dict.get("items")[0],
                                                                     request_params.get("time_aggregation"))
        if DynamicConfig.get_logging_detail_level() >= 1:
            logger.info(f"Starting parameters: Current Time Agg Json: {self.det_def.realtime_current_time_agg_json}",
                        extra=self.extra_log_attributes)
        if self.det_def.realtime_methodology_detail_obj is not None:
            if self.det_def.realtime_populated_template_return_code:
                if self.det_def.realtime_methodology_detail_obj.methodology_status.lower() != "will not run":
                    if self.det_def.realtime_connection_def is not None:
                        self._connection_definition_inst = ConnectionDefinitionUtility(
                            self.det_def.realtime_connection_def)
                    else:
                        logger.error(f"Detection Definition is missing its Connection Definition data.",
                                     extra=self.extra_log_attributes)
                        raise MissingConfigurationError
                else:
                    logger.info(
                        f"Detection Definition is configured with Methodology ID: {self.det_def.realtime_methodology_detail_obj.methodology_id} "
                        f"and Methodology Name: '{self.det_def.realtime_methodology_detail_obj.methodology_name}' "
                        f"and does not need Realtime Services.", extra=self.extra_log_attributes)
                    response = make_response(dict(message="No Realtime Services Needed"))
                    response.status_code = 418
                    return response
            else:
                logger.info(
                    f"Detection Definition with Methodology ID: {self.det_def.realtime_methodology_detail_obj.methodology_id} did not return a populated SQL statement.",
                    extra=self.extra_log_attributes)
                raise MissingConfigurationError
        else:
            logger.error(f"Detection Definition is missing its Realtime Methodology data.",
                         extra=self.det_def.extra_log_attributes)
            raise MissingConfigurationError
        if DynamicConfig.get_logging_detail_level() >= 8:
            self.det_def.log_definition()
            self.conn_def.log_definition()

        # Call methods that need to start processing the data to create realtime data.
        process_data = ProcessData(detection_def_comp=self.det_def, connection_def_comp=self.conn_def,
                                   extra_log_attributes=self.extra_log_attributes, execution_key=self.execution_key)
        # Wrap in True/False check and return appropriate response object and log if necessary
        process_data_results = process_data.run_realtime()
        if not process_data_results.return_code:
            logger.info("Unsuccessful Completion of realtime results processing.", extra=self.extra_log_attributes)
            return False
        logger.info("Successful Completion of realtime results processing.", extra=self.extra_log_attributes)
        return jsonify(RealtimeResultPostSchema().dump(process_data_results.return_payload))
