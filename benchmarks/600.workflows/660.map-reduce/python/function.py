"""Run one stage of this workflow as a SeBS function.

The SEBS_WORKFLOW_STAGE variable names the stage module, so every stage can be
deployed as its own function from one code package. The stages are chained by
an outside driver, following definition.json.
"""

import importlib
import os


def handler(event):
    """Run the configured stage, returning its output and storage byte counts."""
    os.environ["STORAGE_UPLOAD_BYTES"] = "0"
    os.environ["STORAGE_DOWNLOAD_BYTES"] = "0"
    stage = os.environ["SEBS_WORKFLOW_STAGE"]
    result = importlib.import_module("." + stage, __package__).handler(event)
    return {
        "result": result,
        "measurement": {
            "stage": stage,
            "blob.upload": int(os.environ["STORAGE_UPLOAD_BYTES"]),
            "blob.download": int(os.environ["STORAGE_DOWNLOAD_BYTES"]),
        },
    }
