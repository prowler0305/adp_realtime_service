import logging
from collections import namedtuple

from flask import current_app as realtime_service_app
from adp_realtime_api.core import ID_TIME_AGG_EXEC_FORMATTER
from adp_realtime_api.core.connection_def_component import ConnectionDefinitionUtility
from adp_realtime_api.core.detection_def_component import DetectionDefinitionUtility
from adp_realtime_api.core.methodology_handlers.fixed_handler import FixedService
from adp_realtime_api.core.methodology_handlers.fixed_via_api_handler import FixedViaApiService
from adp_realtime_api.core.methodology_handlers.internal_handler import InternalService
from adp_realtime_api.core.methodology_handlers.internal_via_api_handler import InternalViaApiService
from adp_realtime_api.services.api_service import ApiServices
from adp_realtime_api.services.email import EmailServices
from dynamic_config import DynamicConfig

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False
handler.setFormatter(logging.Formatter(ID_TIME_AGG_EXEC_FORMATTER))
logger.addHandler(handler)


class ObjectFactory(object):
    def __init__(self):
        self._builders = dict()

    @property
    def builder_types(self):
        return self._builders.keys()

    def register_builder(self, service_key, builder):
        self._builders[service_key] = builder

    def create(self, service_key, **kwargs):
        builder = self._builders.get(service_key)
        if not builder:
            raise ValueError(service_key)
        return builder(**kwargs)


class MethodologyFactory(ObjectFactory):
    def get(self, handler_id, **kwargs):
        realtime_service_app.logger.info(f"Creating handler for type `{handler_id}`")
        return self.create(service_key=handler_id, **kwargs)


methodology_factory = MethodologyFactory()
methodology_factory.register_builder("internal", InternalService())
methodology_factory.register_builder("fixed", FixedService())
methodology_factory.register_builder("internal_via_api", (InternalViaApiService()))
methodology_factory.register_builder("fixed_via_api", (FixedViaApiService()))


class ProcessData(object):
    def __init__(self, detection_def_comp: DetectionDefinitionUtility, connection_def_comp: ConnectionDefinitionUtility,
                 extra_log_attributes: dict, execution_key=None):
        self.extra_log_attributes = extra_log_attributes
        self._conn_def = connection_def_comp
        self._det_def = detection_def_comp
        self._results = None
        self.email_service = EmailServices()
        self.api_service = ApiServices()

    def run_realtime(self, **kwargs) -> namedtuple:
        """
        Controls the workflow of retrieving, creating, and writing out realtime results.

        :return: namedtuple obj
        """
        # figure out what kind of methodology type do we have (internal or external(i.e.prophet, arima))
        run_response = namedtuple("RunResponseTuple",["return_code","return_payload", "extra"])
        if self._det_def.realtime_methodology_detail_obj.has_handler and self._det_def.realtime_methodology_detail_obj.handler_type is not None:
            # calls and receives (i.e. save into a variable) the factory instance output with the identification type
            handler_interface = methodology_factory.get(self._det_def.realtime_methodology_detail_obj.handler_type)
            # calls that product of the factories (i.e. the class instance returned) process()
            handler_process_result = handler_interface.process(detection_def_comp=self._det_def, conn_def_comp=self._conn_def,
                                                              extra_log_attributes=self.extra_log_attributes)
            if not handler_process_result.status == 'failed':
                if DynamicConfig.get_logging_detail_level() >=5:
                    logging.info(f"handler_process_result: {handler_process_result}", extra=self.extra_log_attributes)
                if DynamicConfig.get_logging_detail_level() >=11:
                    logging.info( f"Results Obj Summary: \n\tSchema: {handler_interface.database_comp.results_df.schema}\n\tShape: {handler_interface.database_comp.results_df.shape}\n\tLast_run_utc: {handler_interface.database_comp.results_obj.last_run_utc_datetime_obj}",extra=self.extra_log_attributes)
                    if handler_interface.database_comp.detected_results_obj is not None:
                        logging.info( f"Detected Results Obj Summary: \n\tSchema: {handler_interface.database_comp.detected_results_df.schema}\n\tShape: {handler_interface.database_comp.detected_results_df.shape}\n\tLast_run_utc: {handler_interface.database_comp.detected_results_obj.last_run_utc_datetime_obj}",extra=self.extra_log_attributes)
                if handler_process_result.details_to_update_payload is None:
                    update_dict = dict(detection_id=self._det_def.detection_id, internal_only=True,
                                       realtime_time_agg_json=dict(time_agg=self._det_def.time_aggregation,
                                                                   time_agg_details_to_update=dict(
                                                                       T_LAST_RUN_UTC=handler_interface.database_comp.new_last_run_utc_str,
                                                                       PROCESS_DURATION=handler_interface.process_duration,
                                                                       ROWS_INSERTED=handler_interface.database_comp.rows_inserted)
                                                                   ))
                    update_resp_nt = self.api_service.update_definition_data(
                            url=f"{realtime_service_app.config.get('CONFIG_SERVICE_URL')}/detection",
                            update_payload=update_dict)
                elif len(handler_process_result.details_to_update_payload) >0:
                    update_dict = dict(detection_id=self._det_def.detection_id
                                           ,internal_only=True
                                           ,realtime_time_agg_json=dict(time_agg=self._det_def.time_aggregation,
                                                                         time_agg_details_to_update= handler_process_result.details_to_update_payload)
                                           )
                    update_resp_nt = self.api_service.update_definition_data(
                            url=f"{realtime_service_app.config.get('CONFIG_SERVICE_URL')}/detection",
                            update_payload=update_dict)
                else:
                    update_dict =dict(detection_id=self._det_def.detection_id
                                      ,internal_only=True
                                      ,realtime_time_agg_json=dict(time_agg=self._det_def.time_aggregation)
                                      )
                    update_resp_nt = run_response(False,None,None)
                    if DynamicConfig.get_logging_detail_level() >= 1:
                        logger.info(
                            f"Processing completed but no updates to definition are required:",
                            extra=self.extra_log_attributes)
                    if not update_resp_nt.return_code:
                        return run_response(False,None,None)

                if DynamicConfig.get_logging_detail_level() >= 1:
                    logger.info(
                        f"Processing completed with the following details: {update_dict.get('realtime_time_agg_json').get('time_agg_details_to_update')}",
                        extra=self.extra_log_attributes)
                return_payload = update_dict.get('realtime_time_agg_json').get('time_agg_details_to_update')
                return_payload['time_aggregation'] = self._det_def.time_aggregation
                return run_response(True,return_payload,None)
            else:
                logger.info(f"Processing failed, no update attempted to definition", extra=self.extra_log_attributes)
        else:
            logger.info(
                f"Incorrect/Invalid handler type `{self._det_def.realtime_methodology_detail_obj.handler_type}` "
                f"specified for Methodology ID: {self._det_def.realtime_methodology_detail_obj.methodology_id} "
                f"Valid registered types are {methodology_factory.builder_types}", extra=self.extra_log_attributes)
            email_subject = f"Error Realtime Service | Invalid/missing Handler Type for Methodology ID: {self._det_def.realtime_methodology_detail_obj.methodology_id}"
            to_address = self._det_def.realtime_methodology_detail_obj.owner_email_addr
            cc_address = self._det_def.owner_email_addr
            email_body = (
                f"Methodology ID: {self._det_def.realtime_methodology_detail_obj.methodology_id} specifies as a "
                f"handler type: {self._det_def.realtime_methodology_detail_obj.handler_type} which is not one of the register types of {methodology_factory.builder_types}")
            self.email_service.send_email(subject=email_subject, to_address=to_address, cc_address=cc_address,
                                          email_content=email_body)
        return run_response(False,None,None)
