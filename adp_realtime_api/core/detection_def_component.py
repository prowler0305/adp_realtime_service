import inspect
import json
import logging
from datetime import datetime
from types import MappingProxyType
from typing import Union, Optional

from flask import current_app as realtime_service_app

from adp_realtime_api.constants import DATETIME_FORMAT
from adp_realtime_api.core import ID_TIME_AGG_FORMATTER
from adp_realtime_api.core.methodology_type_component import MethodologyTypeUtility
from adp_realtime_api.exceptions import WriteAttributeError
from adp_realtime_api.services.api_service import ApiServices

logger = logging.getLogger(__name__)
logger.setLevel(realtime_service_app.logger.level)
handler = logging.StreamHandler()
logger.propagate = False
handler.setFormatter(logging.Formatter(ID_TIME_AGG_FORMATTER))
logger.addHandler(handler)


class DetectionDefinitionUtility(object):
    def __init__(self, definition_data: dict, time_aggregation: str):
        self._definition_data = MappingProxyType(definition_data)
        self._time_aggregation = time_aggregation
        self._api_service = ApiServices()
        self.extra_log_attributes = dict(detection_id=self.detection_id, time_aggregation=self.time_aggregation)
        self._baseline_methodology_obj, self._realtime_methodology_obj = self.__add_methodology_data()

    @property
    def definition_data(self) -> Union[MappingProxyType,None,dict]:
        return self._definition_data

    @definition_data.setter
    def definition_data(self, value):
        raise WriteAttributeError(
            f"{inspect.currentframe().f_code.co_name} is immutable. It can only be set by the constructor of this class")

    @property
    def time_aggregation(self):
        return self._time_aggregation

    @time_aggregation.setter
    def time_aggregation(self, value):
        raise WriteAttributeError(
            f"{inspect.currentframe().f_code.co_name} is immutable. It can only be set by the constructor of this class")

    @property
    def detection_id(self) -> Optional[int]:
        if self.definition_data.get(inspect.currentframe().f_code.co_name) is not None:
            return int(self.definition_data.get(inspect.currentframe().f_code.co_name))
        return None

    @property
    def detection_name(self) -> Optional[str]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def detection_status(self) -> Optional[str]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def baseline_methodology_id(self) -> Optional[int]:
        if self.definition_data.get(inspect.currentframe().f_code.co_name) is not None:
            return int(self.definition_data.get(inspect.currentframe().f_code.co_name))
        return None

    @property
    def realtime_methodology_id(self) -> Optional[int]:
        if self.definition_data.get(inspect.currentframe().f_code.co_name) is not None:
            return int(self.definition_data.get(inspect.currentframe().f_code.co_name))
        return None

    @property
    def baseline_parameters_json(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def baseline_time_agg_json(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def baseline_current_time_agg_json(self) -> Optional[dict]:
        return self.definition_data.get("baseline_time_agg_json").get(self.time_aggregation)

    @property
    def realtime_parameters_json(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def realtime_parameters_lower_cap(self) -> Optional[str]:
        return self.realtime_parameters_json.get("B_LOWER_CAP")

    @property
    def realtime_parameters_upper_cap(self) -> Optional[str]:
        return self.realtime_parameters_json.get("B_UPPER_CAP")

    @property
    def realtime_time_agg_json(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def realtime_current_time_agg_json(self) -> Optional[dict]:
        return self.definition_data.get("realtime_time_agg_json").get(self.time_aggregation)

    @property
    def realtime_current_time_agg_lower_cap(self) -> Optional[str]:
        return self.realtime_current_time_agg_json.get("T_LOWER_CAP")

    @property
    def realtime_current_time_agg_upper_cap(self) -> Optional[str]:
        return self.realtime_current_time_agg_json.get("T_UPPER_CAP")

    @property
    def realtime_current_time_agg_last_run_utc(self) -> Optional[str]:
        return self.realtime_current_time_agg_json.get("T_LAST_RUN_UTC")

    @property
    def realtime_current_time_agg_last_run_utc_datetime_obj(self) -> Optional[datetime]:
        return datetime.strptime(self.realtime_current_time_agg_json.get("T_LAST_RUN_UTC"), DATETIME_FORMAT)

    @property
    def unit_label(self) -> Optional[str]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def description(self) -> Optional[str]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def detection_notes(self) -> Optional[str]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def baseline_conn_id(self) -> Optional[int]:
        if self.definition_data.get(inspect.currentframe().f_code.co_name) is not None:
            return int(self.definition_data.get(inspect.currentframe().f_code.co_name))
        return None

    @property
    def realtime_conn_id(self) -> Optional[int]:
        if self.definition_data.get(inspect.currentframe().f_code.co_name) is not None:
            return int(self.definition_data.get(inspect.currentframe().f_code.co_name))
        return None

    @property
    def conn_settings_json(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def detection_parameters_json(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def detection_parameters_lower_cap(self) -> Optional[str]:
        return self.detection_parameters_json.get("P_LOWER_CAP")

    @property
    def detection_parameters_upper_cap(self) -> Optional[str]:
        return self.detection_parameters_json.get("P_UPPER_CAP")

    @property
    def kpi_id(self) -> Optional[int]:
        if self.definition_data.get("detection_parameters_json").get("P_KPI_ID") is not None:
            return int(self.definition_data.get("detection_parameters_json").get("P_KPI_ID"))
        return None

    @property
    def owner_email_addr(self) -> Optional[list]:
        if self.definition_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.definition_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def supported_by_email_addr(self) -> Optional[list]:
        if self.definition_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.definition_data.get(inspect.currentframe().f_code.co_name).split(",")

    @property
    def runerr_alert_email_addr(self) -> Optional[list]:
        if self.definition_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.definition_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def rec_create_datetime(self) -> Optional[datetime]:
        if self.definition_data.get("rec_create_date") is not None:
            return datetime.strptime(self.definition_data.get("rec_create_date"), "%Y-%m-%d %H:%M:%S")
        return None

    @property
    def rec_create_date(self) -> Optional[str]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def last_update_datetime(self) -> Optional[datetime]:
        if self.definition_data.get("last_update_date") is not None:
            return datetime.strptime(self.definition_data.get("last_update_date"), "%Y-%m-%d %H:%M:%S")
        return None

    @property
    def last_update_date(self) -> Optional[str]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def baseline_methodology_detail(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def baseline_methodology_detail_obj(self) -> Optional[MethodologyTypeUtility]:
        return self._baseline_methodology_obj

    @property
    def realtime_methodology_detail(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def realtime_methodology_detail_obj(self) -> Optional[MethodologyTypeUtility]:
        return self._realtime_methodology_obj

    @property
    def baseline_connection_def(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def realtime_connection_def(self) -> Optional[dict]:
        return self.definition_data.get(inspect.currentframe().f_code.co_name)

    @property
    def baseline_populated_template_obj(self) -> Optional[dict]:
        return self.definition_data.get("baseline_populated_template")

    @property
    def baseline_populated_template_return_code(self) -> Optional[bool]:
        if self.baseline_populated_template_obj is not None:
            return self.baseline_populated_template_obj.get("return_code")
        return None

    @property
    def baseline_populated_template(self) -> Union[list, str, None]:
        if self.baseline_populated_template_obj is not None:
            if self.baseline_populated_template_return_code is not None:
                return self.baseline_populated_template_obj.get("resp_obj")
        return None

    @property
    def realtime_populated_template_obj(self) -> Optional[dict]:
        return self.definition_data.get("realtime_populated_template")

    @property
    def realtime_populated_template_return_code(self) -> Optional[bool]:
        if self.realtime_populated_template_obj is not None:
            return self.realtime_populated_template_obj.get("return_code")
        return None

    @property
    def realtime_populated_template(self) -> Union[list, str, None]:
        if self.realtime_populated_template_obj is not None:
            if self.realtime_populated_template_return_code is not None:
                return self.realtime_populated_template_obj.get("resp_obj")
        return None

    def __add_methodology_data(self) -> tuple:
        """
        Private class used by this class to add in the composite :class:MethodologyDefinition() by either detecting if
        the :dict:definition_data contains the 'baseline' and/or 'realtime' methodology key or get the data by calling
        the configuration service API with the methodology_id value from the definition data
        :return: :class:MethodologyType or None
        """
        meth_obj = dict(baseline=None, realtime=None)
        for meth_type in meth_obj.keys():
            if getattr(self, f"{meth_type}_methodology_detail") is not None:
                meth_obj[meth_type] = MethodologyTypeUtility(methodology_data=getattr(self, f"{meth_type}_methodology_detail"))
            else:
                if getattr(self, f"{meth_type}_methodology_id") is not None:
                    resp_api_tuple = self._api_service.get_definition_data(
                        url=f"{realtime_service_app.config.get('CONFIG_SERVICE_URL')}/{meth_type}_methodology/{getattr(self, f'{meth_type}_methodology_id')}")
                    if resp_api_tuple.return_code:
                        meth_obj[meth_type] = MethodologyTypeUtility(methodology_data=resp_api_tuple.resp_dict.get("items")[0])
                    else:
                        logger.error(f"Detection Definition could not retrieve data for {meth_type} methodology id {getattr(self, f'{meth_type}_methodology_id')}", extra=self.extra_log_attributes)
                else:
                    logger.error(f"Detection Definition is missing a {meth_type} methodology id.", extra=self.extra_log_attributes)

        return meth_obj.get("baseline"), meth_obj.get("realtime")

    def log_definition(self):
        """
        Logs all definition data related to this ID to the console for debugging purposes
        :return: N/A.
        """
        logger.info(json.dumps(dict(self.definition_data), indent=2), extra=self.extra_log_attributes)
        for methodology_type in ["baseline", "realtime"]:
            if getattr(self, f"{methodology_type}_methodology_detail_obj") is not None:
                getattr(self, f"{methodology_type}_methodology_detail_obj").log_definition()
