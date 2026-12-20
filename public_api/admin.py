from django.contrib import admin

from .models import GeographyPrecomputeRequest, SpatialEntityCodeIndex


@admin.register(SpatialEntityCodeIndex)
class SpatialEntityCodeIndexAdmin(admin.ModelAdmin):
    list_display = (
        "entity_type",
        "entity_id",
        "entity_name",
        "olc_code",
        "digipin_code",
        "core_stack_code",
        "state_slug",
        "tehsil_slug",
        "updated_at",
    )
    list_filter = ("entity_type", "state_slug")
    search_fields = (
        "entity_id",
        "entity_name",
        "olc_code",
        "digipin_code",
        "core_stack_code",
        "human_phrase",
    )


@admin.register(GeographyPrecomputeRequest)
class GeographyPrecomputeRequestAdmin(admin.ModelAdmin):
    list_display = (
        "state_name",
        "district_name",
        "tehsil_name",
        "artifact_type",
        "status",
        "request_count",
        "last_requested_at",
        "completed_at",
    )
    list_filter = ("artifact_type", "status", "state_slug")
    search_fields = ("state_name", "district_name", "tehsil_name")
    ordering = ("-request_count", "first_requested_at")
