import json
import logging

import azure.functions as func

from src.silver.pipeline import BATCHES, BatchConflict, transform_batch

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)


def response(data, status):
    return func.HttpResponse(json.dumps(data), status_code=status, mimetype="application/json")


@app.route(route="transform", methods=["POST"], auth_level=func.AuthLevel.FUNCTION)
def transform(req: func.HttpRequest) -> func.HttpResponse:
    batch = req.params.get("batch_id")
    if not batch:
        try:
            body = req.get_json()
            batch = body.get("batch_id") if isinstance(body, dict) else None
        except ValueError:
            pass
    if batch not in BATCHES:
        return response({"error": "batch_id must be DAY1, DAY2 or DAY3"}, 400)
    try:
        from src.common.storage import storage_from_env
        result = transform_batch(batch, storage_from_env())
    except (BatchConflict, FileNotFoundError):
        return response({"error": "Check Bronze readiness and Silver batch history"}, 409)
    except Exception as exc:
        logging.error("Silver %s failed (%s)", batch, type(exc).__name__)
        return response({"error": "Silver transformation failed", "batch_id": batch}, 500)
    return response(result, 200)
