from django.db import models
from django.utils import timezone


class SpatialEntityCodeIndex(models.Model):
    """
    Persistent multi-resolution spatial code index (OLC + DIGIPIN) for every
    recognised CoRE Stack entity (admin boundaries, basins, MWS, villages,
    waterbodies, plans, DPR structures, Commons Connect items).

    Indexed on ``olc_code``, ``digipin_code``, ``enclosing_olc``,
    ``enclosing_digipin``, and ``core_stack_code`` to support fast prefix
    queries and instant lookup without recomputation.
    """

    ENTITY_TYPE_CHOICES = [
        ("state", "State"),
        ("district", "District"),
        ("tehsil", "Tehsil"),
        ("gram_panchayat", "Gram Panchayat"),
        ("basin", "River Basin"),
        ("sub_basin", "River Sub-Basin"),
        ("mws", "Micro-Watershed"),
        ("village", "Village"),
        ("waterbody", "Waterbody"),
        ("zoi", "Waterbody Zone of Influence"),
        ("plan", "Watershed Plan"),
        ("settlement", "Settlement"),
        ("well", "Well"),
        ("waterbody_structure", "Waterbody Structure"),
        ("groundwater_structure", "Groundwater Structure"),
        ("agri_structure", "Irrigation Structure"),
        ("crop_grid", "Cropping Pattern Grid"),
        ("livelihood", "Livelihood"),
        ("agrohorticulture", "Agrohorticulture"),
        ("maintenance", "Maintenance"),
        ("desilting", "Waterbody Desilting Log"),
        ("commons_item", "Commons Connect Item"),
        ("stac_item", "STAC Item"),
    ]

    id = models.BigAutoField(primary_key=True)
    entity_type = models.CharField(
        max_length=32, choices=ENTITY_TYPE_CHOICES, db_index=True
    )
    entity_id = models.CharField(max_length=255, db_index=True)
    entity_name = models.CharField(max_length=255, blank=True, default="")
    state_slug = models.CharField(max_length=128, blank=True, default="", db_index=True)
    district_slug = models.CharField(
        max_length=128, blank=True, default="", db_index=True
    )
    tehsil_slug = models.CharField(max_length=128, blank=True, default="", db_index=True)
    anchor_lat = models.FloatField()
    anchor_lon = models.FloatField()
    area_ha = models.FloatField(null=True, blank=True)
    olc_code = models.CharField(max_length=20, db_index=True)
    olc_locality = models.CharField(max_length=255, blank=True, default="")
    digipin_code = models.CharField(
        max_length=10, null=True, blank=True, db_index=True
    )
    enclosing_olc = models.CharField(
        max_length=20, null=True, blank=True, db_index=True
    )
    enclosing_digipin = models.CharField(
        max_length=10, null=True, blank=True, db_index=True
    )
    core_stack_code = models.CharField(max_length=160, db_index=True)
    human_phrase = models.CharField(max_length=512, blank=True, default="")
    codes_payload = models.JSONField(default=dict)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "public_api_spatial_entity_code_index"
        unique_together = (
            ("entity_type", "entity_id", "state_slug", "district_slug", "tehsil_slug"),
        )
        indexes = [
            models.Index(fields=["state_slug", "district_slug", "tehsil_slug"]),
            models.Index(fields=["entity_type", "olc_code"]),
            models.Index(fields=["entity_type", "digipin_code"]),
        ]
        verbose_name = "Spatial Entity Code Index"
        verbose_name_plural = "Spatial Entity Code Index"

    def __str__(self) -> str:
        return f"{self.core_stack_code} ({self.digipin_code or 'no-digipin'})"


class GeographyPrecomputeRequest(models.Model):
    """
    Demand-driven auto-precompute queue across CoRE Stack.

    Whenever a user or client accesses a geography whose precomputed location
    codes or dataset artifacts are not yet available, CoRE Stack records and
    prioritizes the request here so background workers / daily schedules
    precompute and make that geography ready within 24 hours.
    """

    ARTIFACT_CHOICES = [
        ("location_codes", "Multi-Resolution Location Codes"),
        ("tehsil_excel", "Tehsil Tabular Datasets"),
        ("mws_geometries", "Micro-Watershed Geometries"),
        ("village_geometries", "Village Geometries"),
        ("waterbodies", "Surface Waterbodies & ZOI"),
        ("stac_specs", "STAC Catalog Metadata"),
    ]

    STATUS_CHOICES = [
        ("queued", "Queued"),
        ("processing", "Processing"),
        ("ready", "Ready"),
        ("needs_upstream_layer", "Needs Upstream Layer Generation"),
        ("failed", "Failed"),
    ]

    id = models.BigAutoField(primary_key=True)
    state_name = models.CharField(max_length=128)
    district_name = models.CharField(max_length=128, blank=True, default="")
    tehsil_name = models.CharField(max_length=128, blank=True, default="")
    state_slug = models.CharField(max_length=128, db_index=True)
    district_slug = models.CharField(max_length=128, blank=True, default="", db_index=True)
    tehsil_slug = models.CharField(max_length=128, blank=True, default="", db_index=True)
    artifact_type = models.CharField(
        max_length=32, choices=ARTIFACT_CHOICES, default="location_codes", db_index=True
    )
    status = models.CharField(
        max_length=32, choices=STATUS_CHOICES, default="queued", db_index=True
    )
    request_count = models.PositiveIntegerField(default=1)
    sample_query = models.JSONField(default=dict, blank=True)
    first_requested_at = models.DateTimeField(default=timezone.now)
    last_requested_at = models.DateTimeField(auto_now=True)
    completed_at = models.DateTimeField(null=True, blank=True)
    error_message = models.TextField(blank=True, default="")

    class Meta:
        db_table = "public_api_geography_precompute_request"
        unique_together = (
            ("state_slug", "district_slug", "tehsil_slug", "artifact_type"),
        )
        ordering = ["-request_count", "first_requested_at"]
        indexes = [
            models.Index(fields=["status", "-request_count"]),
        ]
        verbose_name = "Geography Precompute Request"
        verbose_name_plural = "Geography Precompute Requests"

    def __str__(self) -> str:
        loc = "/".join(p for p in (self.state_name, self.district_name, self.tehsil_name) if p)
        return f"{loc} [{self.artifact_type}] ({self.status}, hits={self.request_count})"
