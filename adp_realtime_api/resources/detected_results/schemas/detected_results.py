from marshmallow import fields, Schema, INCLUDE, EXCLUDE
from marshmallow.validate import OneOf

from adp_realtime_api.constants import TIME_AGG_CHOICES, DATETIME_FORMAT
from adp_realtime_api.resources.base_schemas import PaginationSchema
from adp_realtime_api.resources.parent_results_schema import ResultsBaseSchema


class DetectedResultsSchema(ResultsBaseSchema):
    class Meta:
        ordered = True
        unknown = EXCLUDE
    final_anomaly = fields.Boolean(dump_only=True)
    metric_value = fields.Integer(dump_only=True)
    observation_count = fields.Integer(dump_only=True)
    published_flag = fields.Boolean(dump_only=True)
    realtime_transition_date = fields.DateTime(format=DATETIME_FORMAT, dump_only=True)
    anomalies_only = fields.Boolean(load_only=True)


class RealtimeResultPostSchema(Schema):
    detection_id = fields.Integer(required=True, load_only=True)
    time_aggregation = fields.Str(required=True,
                                  validate=OneOf(choices=TIME_AGG_CHOICES))
    T_LAST_RUN_UTC = fields.String(dump_only=True)
    PROCESS_DURATION = fields.Number(dump_only=True)
    ROWS_INSERTED = fields.Number(dump_only=True)
    config_service_error = fields.Boolean(dump_only=True)


class DetectedResultsPaginationSchema(PaginationSchema):
    items = fields.List(fields.Nested(DetectedResultsSchema))
