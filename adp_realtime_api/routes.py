from flask import current_app as adp_realtime_api

"""
Import statements for <Flask.MethodView> subclasses go here.
Example:
"""
from adp_realtime_api.views.example_view import ExampleView

example_view = ExampleView.as_view(name="example_view")


adp_realtime_api.add_url_rule('/', view_func=example_view, methods=['GET'])
