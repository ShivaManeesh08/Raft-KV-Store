"""JSON-line operational logs; command payloads and request values are not logged."""
from datetime import datetime, timezone
import json
import logging


class JsonFormatter(logging.Formatter):
    def format(self, record):
        obj={"timestamp":datetime.fromtimestamp(record.created,timezone.utc).isoformat(),
             "level":record.levelname,"logger":record.name,"event":record.getMessage()}
        for name in ("node","role","term","host","port","error"):
            if hasattr(record,name):obj[name]=getattr(record,name)
        if record.exc_info:
            # No traceback values or request bodies in the operational log.
            obj["exception_type"]=record.exc_info[0].__name__
        return json.dumps(obj,ensure_ascii=True)


def configure():
    handler=logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root=logging.getLogger()
    root.handlers[:]=[handler]
    root.setLevel(logging.INFO)
