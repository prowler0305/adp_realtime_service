import multiprocessing
import os

workers = int(os.environ.get("gunicorn_processes","2"))
timeout = int(os.environ.get("gunicorn_timeout_seconds","300"))
bind = os.environ.get('gunicorn_bind', "0.0.0.0:5001")
forwarded_allow_ips = "*"
accesslog = "-"
errorlog = "-"
loglevel = os.environ.get("log_level", "INFO")
