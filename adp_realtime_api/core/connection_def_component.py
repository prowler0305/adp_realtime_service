import inspect
import json
import os
from datetime import datetime
from types import MappingProxyType
from typing import Union, Optional

from flask import current_app as realtime_service_app

from adp_realtime_api.exceptions import WriteAttributeError
from adp_realtime_api.services.api_service import ApiServices
from dynamic_config import DynamicConfig


class ConnectionDefinitionUtility(object):
    def __init__(self, connection_def_data):
        self._connection_def_data = MappingProxyType(connection_def_data)
        self._api_service = ApiServices()
        self._connection_type_data = self.__add_connection_type_data()

    @property
    def connection_def_data(self) -> Optional[dict]:
        return self._connection_def_data

    @connection_def_data.setter
    def connection_def_data(self, value):
        raise WriteAttributeError(
            f"{inspect.currentframe().f_code.co_name} is immutable. It can only be set by the constructor of this class")

    @property
    def connection_type_data(self) -> Optional[dict]:
        return self._connection_type_data

    @connection_type_data.setter
    def connection_type_data(self, value: dict):
        raise WriteAttributeError(
            f"{inspect.currentframe().f_code.co_name} is immutable. It can only be set by the constructor of this class")

    @property
    def conn_id(self) -> Optional[int]:
        if self.connection_def_data.get(inspect.currentframe().f_code.co_name) is not None:
            return int(self.connection_def_data.get(inspect.currentframe().f_code.co_name))
        return None

    @property
    def connection_name(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def conn_def_type_id(self) -> Optional[int]:
        if self.connection_def_data.get("conn_type_id") is not None:
            return self.connection_def_data.get("conn_type_id")
        return None

    @property
    def conn_status(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def host(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def port(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def service(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def schema(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def realm(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def fqdn(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def principal(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def keytab_env(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def keytab_path_env(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def user_env(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def pass_env(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def topic_list(self) -> Optional[list]:
        if self._connection_def_data.get("topiclist") is not None:
            return self.connection_def_data.get("topiclist").split(",")
        return None

    @property
    def owner_email_addr(self) -> Optional[list]:
        if self.connection_def_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.connection_def_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def supported_by_email_addr(self) -> Optional[list]:
        if self.connection_def_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.connection_def_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def runerr_alert_email_addr(self) -> Optional[list]:
        if self.connection_def_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.connection_def_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def update_by_email_addr(self) -> Optional[list]:
        if self.connection_def_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.connection_def_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def connection_parameters_json(self) -> Optional[dict]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def conn_settings_json(self) -> Optional[dict]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def connection_notes(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def rec_create_datetime(self) -> Optional[datetime]:
        if self.connection_def_data.get("rec_create_date") is not None:
            return datetime.strptime(self.connection_def_data.get("rec_create_date"), "%Y-%m-%d %H:%M:%S")
        return None

    @property
    def rec_create_date(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def last_update_datetime(self) -> Optional[datetime]:
        if self.connection_def_data.get("last_update_date") is not None:
            return datetime.strptime(self.connection_def_data.get("last_update_date"), "%Y-%m-%d %H:%M:%S")
        return None

    @property
    def last_update_date(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def connection_type(self) -> Optional[dict]:
        return MappingProxyType(self.connection_def_data.get(inspect.currentframe().f_code.co_name))

    @property
    def conn_type_id(self) -> Optional[int]:
        if self.connection_type_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.connection_type_data.get(inspect.currentframe().f_code.co_name)
        return None

    @property
    def conn_type_name(self) -> Optional[str]:
        return self.connection_type_data.get(inspect.currentframe().f_code.co_name)

    @property
    def conn_type_status(self) -> Optional[str]:
        return self.connection_type_data.get(inspect.currentframe().f_code.co_name)

    @property
    def driver(self) -> Optional[str]:
        return self.connection_type_data.get(inspect.currentframe().f_code.co_name)

    @property
    def url_template(self) -> Optional[str]:
        return self.connection_type_data.get(inspect.currentframe().f_code.co_name)

    @property
    def conn_variable_list(self) -> Optional[list]:
        if self.connection_type_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.connection_type_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def conn_type_parameters_json(self) -> Optional[dict]:
        return self.connection_type_data.get(inspect.currentframe().f_code.co_name)

    @property
    def conn_type_notes(self) -> Optional[str]:
        return self.connection_type_data.get(inspect.currentframe().f_code.co_name)

    @property
    def pipeline_uri_template(self) -> Optional[str]:
        return self.connection_type_data.get(inspect.currentframe().f_code.co_name)

    @property
    def populated_connect_string(self) -> Optional[str]:
        return self.connection_def_data.get(inspect.currentframe().f_code.co_name)

    @property
    def connection_string(self) -> Optional[str]:

        if self.populated_connect_string is not None:
            return self.populated_connect_string.format(os.getenv(self.user_env))
        return None

    @property
    def cursor_configuration(self) -> Optional[dict]:
        if self.connection_parameters_json is not None:
            return self.connection_parameters_json.get(inspect.currentframe().f_code.co_name)
        return None

    def __add_connection_type_data(self) -> Optional[MappingProxyType]:
        """
        Private class used by this class to add in the composite :class:MethodologyDefinition() by either detecting if
        the :dict:definition_data contains the 'methodology_type_detail' key or get the data by calling the configuration service API
        with the methodology_id value from the definition data
        :return: :class:MethodologyType or None
        """
        if self.connection_type is not None:
            return MappingProxyType(self.connection_type)
        else:
            if self.conn_def_type_id is not None:
                resp_api_tuple = self._api_service.get_definition_data(
                    url=f"{realtime_service_app.config.get('CONFIG_SERVICE_URL')}/connection_type/{self.conn_def_type_id}")
                if resp_api_tuple.return_code:
                    return MappingProxyType(resp_api_tuple.resp_dict.get("items")[0])
                else:
                    realtime_service_app.logger.error(f"Connection Definition {self.conn_id} could not retrieve data for specified connection type id {self.conn_def_type_id}.")
            else:
                realtime_service_app.logger.error(f"Connection Definition {self.conn_id} is missing the connection type id.")
        return None

    def log_definition(self):
        """
        Logs all definition data related to this ID to the console for debugging purposes
        :return: N/A.
        """
        if DynamicConfig.get_logging_detail_level() >= 6:
            realtime_service_app.logger.info(f'Environment variables: {json.dumps(dict(os.environ),indent=2)}')
        realtime_service_app.logger.info(json.dumps(dict(self.connection_def_data), indent=2))
        if self.connection_type_data is not None:
            realtime_service_app.logger.info(json.dumps(dict(self.connection_type_data), indent=2))
