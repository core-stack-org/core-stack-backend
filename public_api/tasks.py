"""Celery background tasks for location code precomputation and demand queue processing."""

from celery import shared_task

from .location_code_service import (
    precompute_tehsil_location_codes,
    process_geography_demand_queue,
)


@shared_task(name="public_api.precompute_tehsil_location_codes")
def precompute_tehsil_location_codes_task(state: str, district: str, tehsil: str) -> dict:
    """Precompute and persist multi-resolution OLC & DIGIPIN codes for one tehsil."""
    return precompute_tehsil_location_codes(state, district, tehsil)


@shared_task(name="public_api.process_geography_demand_queue")
def process_geography_demand_queue_task(max_items: int = 100) -> dict:
    """
    Daily / scheduled task draining GeographyPrecomputeRequest so every
    geography requested by users is precomputed and ready within 24 hours.
    """
    return process_geography_demand_queue(max_items=max_items)
