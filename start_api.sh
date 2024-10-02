#!/bin/bash
echo --------------------------------- Starting REALTIME SERVICE REST API Application ----------------------------------
gunicorn --config=gunicorn_conf.py app:adp_realtime_app