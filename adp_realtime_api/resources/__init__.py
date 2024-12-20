from flask_restful import Api
from adp_realtime_api.resources.errors import errors

adp_realtime_api = Api(prefix="/api/v1", errors=errors)
from adp_realtime_api.resources.detected_results.detected_results import AdpDetectedResults

adp_realtime_api.add_resource(AdpDetectedResults, "/results", methods=["GET"])
adp_realtime_api.add_resource(AdpDetectedResults, "/results/realtime", methods=["POST"], endpoint="create_detected_results")
