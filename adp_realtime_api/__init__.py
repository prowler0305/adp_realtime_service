import json
import logging
import os

import sys
from flask import Flask
from flask_cors import CORS
from adp_realtime_api.models import db


def create_app(test_config: bool = False) -> Flask:
    """
    :return: Flask-Script Manager instantiated object
    """

    adp_realtime_app = Flask(__name__)
    adp_realtime_app.config.from_object(os.environ.get('app_env'))
    adp_realtime_app.json.sort_keys = adp_realtime_app.config.get("JSON_SORT_KEYS")
    if test_config:
        # INFO Turn on FLask TESTING configuration
        adp_realtime_app.config.update(dict(TESTING=True))

    cors = CORS(adp_realtime_app, resources={r"/api/*": {"origins": "*"}})
    db.init_app(adp_realtime_app)

    with adp_realtime_app.app_context():
        from . import routes, app_handlers
        from adp_realtime_api.resources import adp_realtime_api
        adp_realtime_api.init_app(adp_realtime_app)
    f = logging.Formatter('%(asctime)s: %(levelname)s %(module)s|%(funcName)s|%(lineno)d: %(message)s')
    adp_realtime_app.logger.handlers[0].setFormatter(f)
    adp_realtime_app.logger.info(f"App Environment configured with {os.environ.get('app_env')} settings.")
    return adp_realtime_app
