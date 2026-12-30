"""The public API's v2 envelope: {status, error_message, data}."""

from rest_framework import status as http
from rest_framework.response import Response
from rest_framework.views import exception_handler as drf_exception_handler


def ok(data=None, status=http.HTTP_200_OK):
    return Response({"status": "success", "error_message": None, "data": data}, status=status)


def error(message, status=http.HTTP_400_BAD_REQUEST, data=None):
    return Response({"status": "error", "error_message": message, "data": data}, status=status)


def exception_handler(exc, context):
    """DRF errors (auth, throttling, parsing) in the same envelope."""
    response = drf_exception_handler(exc, context)
    if response is None:
        return None
    detail = response.data.get("detail") if isinstance(response.data, dict) else None
    message = str(detail) if detail else "Request failed"
    response.data = {"status": "error", "error_message": message, "data": None}
    return response
