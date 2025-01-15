import logging

from flask.logging import default_handler

from adp_realtime_api import create_app

adp_realtime_app = create_app()

if __name__ != '__main__':
    gunicorn_logger = logging.getLogger("gunicorn.error")
    adp_realtime_app.logger.handlers = gunicorn_logger.handlers
    adp_realtime_app.logger.setLevel(gunicorn_logger.level)
    adp_realtime_app.logger.removeHandler(default_handler)


if __name__ == '__main__':
    adp_realtime_app.run(host=adp_realtime_app.config.get("HOST"), port=adp_realtime_app.config.get("PORT"))
