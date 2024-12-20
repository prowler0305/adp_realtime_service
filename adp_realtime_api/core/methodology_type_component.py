import inspect
import json
from datetime import datetime
from distutils.util import strtobool
from types import MappingProxyType
from typing import Optional, Literal

from flask import current_app as realtime_service_app

from adp_realtime_api.exceptions import WriteAttributeError


class MethodologyTypeUtility(object):
    def __init__(self, methodology_data: dict):
        self._methodology_data = MappingProxyType(methodology_data)

    @property
    def methodology_data(self) -> Optional[dict]:
        return self._methodology_data

    @methodology_data.setter
    def methodology_data(self, value):
        raise WriteAttributeError(
            f"{inspect.currentframe().f_code.co_name} is immutable. It can only be set by the constructor of this class")

    @property
    def methodology_id(self) -> Optional[int]:
        if self._methodology_data.get("baseline_methodology_id") is not None:
            return int(self._methodology_data.get("baseline_methodology_id"))

        if self._methodology_data.get("realtime_methodology_id") is not None:
            return int(self._methodology_data.get("realtime_methodology_id"))

        return None

    @property
    def methodology_name(self) -> Optional[str]:
        return self._methodology_data.get(inspect.currentframe().f_code.co_name)

    @property
    def methodology_status(self) -> Optional[str]:
        return self._methodology_data.get(inspect.currentframe().f_code.co_name)

    @property
    def methodology_notes(self) -> Optional[str]:
        return self._methodology_data.get(inspect.currentframe().f_code.co_name)

    @property
    def methodology_template(self) -> Optional[str]:
        return self._methodology_data.get(inspect.currentframe().f_code.co_name)

    @property
    def methodology_json(self) -> Optional[dict]:
        return self._methodology_data.get(inspect.currentframe().f_code.co_name)

    @property
    def key_fields(self) -> Optional[dict]:
        return self.methodology_json.get("KeyFields")

    @property
    def key_field_defaults(self) -> Optional[dict]:
        return self.methodology_json.get("KeyFieldDefaults")

    @property
    def valid_connection_types(self) -> Optional[list]:
        return self.methodology_json.get("ValidForConnectionTypes", list())

    @property
    def valid_connection_defs(self) -> Optional[list]:
        return self.methodology_json.get("ValidForConnectionDefinitions", list())

    @property
    def owner_email_addr(self) -> Optional[list]:
        if self.methodology_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.methodology_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def supported_by_email_addr(self) -> Optional[list]:
        if self.methodology_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.methodology_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def updated_by_email_addr(self) -> Optional[list]:
        if self.methodology_data.get(inspect.currentframe().f_code.co_name) is not None:
            return self.methodology_data.get(inspect.currentframe().f_code.co_name).split(",")
        return None

    @property
    def rec_create_datetime(self) -> Optional[datetime]:
        if self.methodology_data.get("rec_create_date") is not None:
            return datetime.strptime(self.methodology_data.get("rec_create_date"), "%Y-%m-%d %H:%M:%S")
        return None

    @property
    def rec_create_date(self) -> Optional[str]:
        return self.methodology_data.get(inspect.currentframe().f_code.co_name)

    @property
    def last_update_datetime(self) -> Optional[datetime]:
        if self.methodology_data.get("last_update_date") is not None:
            return datetime.strptime(self.methodology_data.get("last_update_date"), "%Y-%m-%d %H:%M:%S")
        return None

    @property
    def last_update_date(self) -> Optional[str]:
        return self.methodology_data.get(inspect.currentframe().f_code.co_name)

    @property
    def has_handler(self) -> bool:
        if self.methodology_json.get("handler") is not None and isinstance(self.methodology_json.get("handler"), dict):
            return True
        return False

    @property
    def handler_type(self) -> Optional[str]:
        if self.has_handler:
            return self.methodology_json.get("handler").get("type")

    @property
    def is_external(self) -> Literal[0, 1]:
        return strtobool(self.methodology_json.get("external", "False"))

    @property
    def external_kwarg_defaults(self) -> dict:
        if self.is_external:
            return self.methodology_json.get("external").get("kwarg_defaults", dict())
        return dict()

    def override_kwarg_defaults(self, **kwargs) -> dict:
        """
        Provides mechanism to p
        :param kwargs:
        :return:
        """
        ret_value = dict()
        if len(kwargs) > 0:
            for kw in self.external_kwarg_defaults.keys():
                if kw in kwargs.keys():
                    ret_value[kw]=kwargs[kw]
        return ret_value

    def log_definition(self):
        """
        Logs the contents of the private attribute _methodology_data to the console for debugging purposes
        :return: N/A.
        """
        realtime_service_app.logger.info(json.dumps(dict(self._methodology_data), indent=2))
