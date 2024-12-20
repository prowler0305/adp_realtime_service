import json
import os
from typing import Optional

import requests
from collections import namedtuple
from datetime import datetime
from flask import current_app as realtime_service_app
from requests import Response
from requests.exceptions import ConnectionError
from requests.adapters import HTTPAdapter, RetryError
from urllib3 import Retry
from urllib3.exceptions import InsecureRequestWarning

from adp_realtime_api.services.email import EmailServices
from dynamic_config import DynamicConfig

requests.packages.urllib3.disable_warnings(InsecureRequestWarning)


class ApiServices(object):
    """
    Encapsulates integration of calling other REST APIs via configurations settings and methods.
    """

    def __init__(self):
        self.email_service = EmailServices()
        self.api_session = requests.Session()
        self.num_retries = 5
        self._retries = Retry(total=self.num_retries, backoff_factor=0.1, raise_on_status=True,
                              status_forcelist=[500, 502, 503, 504])
        self.api_session.mount("https://", HTTPAdapter(max_retries=self._retries))
        self.retry_err_msg = f"{realtime_service_app.config.get('POD_HOSTNAME')} has exceeded max retries ({self.num_retries})."
        self.conn_err_msg = f"{realtime_service_app.config.get('POD_HOSTNAME')} could not connect to REST API"
        self.maintainers = DynamicConfig.config_map_tuple.config_map_dict.get("platform_maintainers")

    def _get_request(self, requested_url: str, query_params: dict) -> Response:
        """
        Executes an HTTP Get Request to the URL provided using the api_session HTTP request adapter. If certain
        status codes are encountered (:'status_forcelist':) a retry is automatically done up to the maximum number of
        retries (:'self.num_retries':) before a MaxRetryException is thrown.

        All connection error exceptions are caught and logged as well.

        :param requested_url: The FQDN of the url to be called
        :param query_params: A dictionary of parameters to be added to the query string.
        :return: HTTP Response object
        """
        try:
            return self.api_session.get(requested_url, params=query_params, verify=False)
        except RetryError as re:
            realtime_service_app.logger.exception(f"Max Number of retries called to Rest API URL {requested_url}")
            raise re
        except ConnectionError as ce:
            realtime_service_app.logger.exception(
                f"Could not connect to REST API at URL: {requested_url}")
            raise ce

    def _put_request(self, requested_url: str, put_body_payload: dict) -> Response:
        """
        Executes an HTTP PUT Request to the URL provided using the api_session HTTP request adapter. If certain
        status codes are encountered (:'status_forcelist':) a retry is automatically done up to the maximum number of
        retries (:'self.num_retries':) before a MaxRetryException is thrown.

        All connection error exceptions are caught and logged as well.

        :param requested_url: The FQDN of the url to be called
        :param put_body_payload: A dictionary of parameters to be added to the body of the PUT request via the :'data':
                                parameter to the requests.put()
        :return: HTTP Response object
        """
        try:
            return self.api_session.put(requested_url, json=put_body_payload, verify=False)
        except RetryError as re:
            realtime_service_app.logger.exception(f"Max Number of retries called to Rest API URL {requested_url}")
            raise re
        except ConnectionError as ce:
            realtime_service_app.logger.exception(
                f"Could not connect to REST API at URL: {requested_url}")
            raise ce

    def _post_request(self, requested_url: str, post_body_payload: dict) -> Response:
        """
        Executes an HTTP POST Request to the URL provided using the api_session HTTP request adapter. If certain
        status codes are encountered (:'status_forcelist':) a retry is automatically done up to the maximum number of
        retries (:'self.num_retries':) before a MaxRetryException is thrown.


        All connection error exceptions are caught and logged as well.


        :param requested_url: The FQDN of the url to be called
        :param post_body_payload: A dictionary of parameters to be added to the body of the POST request via the :'data':
                                parameter to the requests.post()
        :return: HTTP Response object
        """
        try:
            return self.api_session.post(requested_url, data=post_body_payload, verify=False)
        except RetryError as re:
            realtime_service_app.logger.exception(f"Max Number of retries called to Rest API URL {requested_url}")
            raise re
        except ConnectionError as ce:
            realtime_service_app.logger.exception(
                f"Could not connect to REST API at URL: {requested_url}")
            raise ce

    def get_definition_data(self, url: str, query_args: Optional[dict] = None) -> namedtuple:
        """
        Call the endpoint of the REST API for a given `kpi_id` using an HTTP GET


        :param url: The FQ url to the endpoint to retrieve data from.
        :type url: str
        :param query_args: Optional Dictionary object of arguments needed to pass.
        :type query_args: dict or None if no query args needed in which an empty dictionary is passed.
        :return: NamedTuple object with overall return code, Response object, dict of JSON payload from Response or None
         if any error/exception occurs
        """
        api_resp_tuple = namedtuple("ApiGetResp", ["return_code", "api_resp", "resp_dict"])
        try:
            api_resp = self._get_request(requested_url=f"{url}", query_params=query_args if query_args is not None else dict())
            if api_resp.status_code == requests.codes.ok:
                try:
                    return api_resp_tuple(True, api_resp, api_resp.json())
                except ValueError:
                    realtime_service_app.logger.exception(f"Data returned is not in valid JSON format")
                    return api_resp_tuple(False, api_resp, None)
            else:
                realtime_service_app.logger.error(
                    f"Retrieving information returned status code: {api_resp.status_code} | Reason: {api_resp.reason}")
                return api_resp_tuple(False, api_resp, None)

        except RetryError:
            self.email_service.send_email(subject=self.retry_err_msg, to_address=self.maintainers,
                                          email_content=f"Call to url: {url} | with parameters {query_args}")
            return api_resp_tuple(False, None, None)
        except ConnectionError:
            self.email_service.send_email(subject=self.conn_err_msg, to_address=self.maintainers,
                                          email_content=f"Call to url: {url} | with parameters {query_args}")
            return api_resp_tuple(False, None, None)

    def update_definition_data(self, update_payload: dict, url: str) -> namedtuple:
        """
        Call the endpoint of the REST API given using an HTTP PUT

        :param url: The FQ url to the endpoint to retrieve data from.
        :type url: str
        :param update_payload: Optional Dictionary object of arguments needed to pass.
        :type update_payload: dict
        :return: NamedTuple object with overall return code, Response object, dict of JSON payload from Response or None
         if any error/exception occurs
        """
        api_resp_tuple = namedtuple("ApiPutResp", ["return_code", "api_resp", "resp_dict"])
        try:
            api_resp = self._put_request(requested_url=url, put_body_payload=update_payload)
            if api_resp.status_code == requests.codes.ok:
                try:
                    if DynamicConfig.get_logging_detail_level() >= 7:
                        realtime_service_app.logger.info(f"Call to url: {url} with payload {json.dumps(update_payload, indent=2)}. Status Code: {api_resp.status_code} | Reason: {api_resp.reason}")
                    return api_resp_tuple(True, api_resp, api_resp.json())
                except ValueError:
                    realtime_service_app.logger.exception(f"Data returned is not in valid JSON format")
                    return api_resp_tuple(False, api_resp, None)
            else:
                realtime_service_app.logger.info(f"Call to url: {url} with payload {json.dumps(update_payload, indent=2)} failed. Status Code: {api_resp.status_code} | Reason: {api_resp.reason}")
                return api_resp_tuple(False, api_resp, None)
        except RetryError:
            self.email_service.send_email(subject=self.retry_err_msg, to_address=self.maintainers,
                                          email_content=f"Call to url: {url} | with update payload {json.dumps(update_payload, indent=2)}")
            return api_resp_tuple(False, None, None)
        except ConnectionError:
            self.email_service.send_email(subject=self.conn_err_msg, to_address=self.maintainers,
                                          email_content=f"Call to url: {url} | with update payload {json.dumps(update_payload, indent=2)}")
            return api_resp_tuple(False, None, None)
