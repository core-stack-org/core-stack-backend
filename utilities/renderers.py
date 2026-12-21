import math
from decimal import Decimal

from rest_framework.renderers import JSONRenderer

try:
    import numpy as _np
except ImportError:
    _np = None

try:
    import pandas as _pd
except ImportError:
    _pd = None


def round_floats(payload, precision=2):
    if isinstance(payload, dict):
        return {
            key: value
            if key == "coordinates"
            else round_floats(value, precision)
            for key, value in payload.items()
        }
    if isinstance(payload, list):
        return [round_floats(item, precision) for item in payload]
    if isinstance(payload, tuple):
        return tuple(round_floats(item, precision) for item in payload)
    if isinstance(payload, Decimal):
        try:
            f = float(payload)
        except Exception:
            return None
        if not math.isfinite(f):
            return None
        return round(f, precision)
    if isinstance(payload, float):
        if not math.isfinite(payload):
            return None
        return round(payload, precision)
    if _np is not None and isinstance(payload, _np.generic):
        if _np.issubdtype(type(payload), _np.floating):
            val = float(payload)
            if not math.isfinite(val):
                return None
            return round(val, precision)
        if _np.issubdtype(type(payload), _np.integer):
            return int(payload)
        if _np.issubdtype(type(payload), _np.bool_):
            return bool(payload)
    if _pd is not None and payload is _pd.NA:
        return None
    return payload


class RoundedJSONRenderer(JSONRenderer):
    """
    Global JSON renderer that trims all float/Decimal values to 2 decimals.
    """

    def render(self, data, accepted_media_type=None, renderer_context=None):
        rounded_data = round_floats(data, precision=2)
        return super().render(
            rounded_data,
            accepted_media_type=accepted_media_type,
            renderer_context=renderer_context,
        )
