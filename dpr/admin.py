from django.contrib import admin
from django.utils import timezone
from django.utils.html import format_html

from .models import (
    Agri_maintenance,
    GW_maintenance,
    ODK_agri,
    ODK_crop,
    ODK_groundwater,
    ODK_livelihood,
    ODK_settlement,
    ODK_waterbody,
    ODK_well,
    SWB_maintenance,
    SWB_RS_maintenance,
    ODK_agrohorticulture,
    Overpass_Block_Details,
    DPR_Report,
    DPRStatusHistory,
)


@admin.register(ODK_settlement)
class ODKSettlementAdmin(admin.ModelAdmin):
    list_display = [
        "settlement_id",
        "settlement_name",
        "block_name",
        "plan_id",
        "plan_name",
        "number_of_households",
        "settlement_status",
        "submission_time",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = [
        "block_name",
        "settlement_status",
        "status_re",
        "largest_caste",
        "plan_id",
        "plan_name",
        "is_moderated",
        "is_deleted",
    ]
    search_fields = [
        "settlement_name",
        "settlement_id",
        "block_name",
        "submitted_by",
        "plan_name",
        "plan_id",
    ]
    readonly_fields = [
        "uuid",
        "system",
        "gps_point",
        "farmer_family",
        "livestock_census",
        "data_before_moderation",
        "modified_data_settlement",
    ]
    ordering = ["-submission_time"]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "settlement_id",
                    "settlement_name",
                    "block_name",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        (
            "Location",
            {
                "fields": ("latitude", "longitude", "gps_point"),
                "classes": ("collapse",),
            },
        ),
        (
            "Demographics",
            {
                "fields": (
                    "number_of_households",
                    "largest_caste",
                    "smallest_caste",
                    "settlement_status",
                )
            },
        ),
        (
            "NREGA Information",
            {
                "fields": (
                    "nrega_job_aware",
                    "nrega_job_applied",
                    "nrega_job_card",
                    "nrega_without_job_card",
                    "nrega_work_days",
                    "nrega_past_work",
                    "nrega_raise_demand",
                    "nrega_demand",
                    "nrega_issues",
                    "nrega_community",
                ),
                "classes": ("collapse",),
            },
        ),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "settlement_demand_status",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "submission_time",
                    "submitted_by",
                    "status_re",
                    "uuid",
                    "system",
                ),
                "classes": ("collapse",),
            },
        ),
        (
            "Data",
            {
                "fields": (
                    "farmer_family",
                    "livestock_census",
                    "data_settlement",
                    "modified_data_settlement",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(ODK_well)
class ODKWellAdmin(admin.ModelAdmin):
    list_display = [
        "well_id",
        "beneficiary_settlement",
        "block_name",
        "plan_id",
        "plan_name",
        "owner",
        "households_benefitted",
        "is_functional",
        "submission_time",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = [
        "block_name",
        "is_functional",
        "need_maintenance",
        "caste_uses",
        "status_re",
        "plan_id",
        "plan_name",
        "is_moderated",
        "is_deleted",
    ]
    search_fields = [
        "well_id",
        "beneficiary_settlement",
        "owner",
        "block_name",
        "plan_name",
    ]
    readonly_fields = [
        "uuid",
        "system",
        "gps_point",
        "data_before_moderation",
        "modified_data_well",
    ]
    ordering = ["-submission_time"]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "well_id",
                    "beneficiary_settlement",
                    "block_name",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        (
            "Owner and Usage",
            {"fields": ("owner", "households_benefitted", "caste_uses")},
        ),
        ("Status", {"fields": ("is_functional", "need_maintenance", "status_re")}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "well_demand_status",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Location",
            {
                "fields": ("latitude", "longitude", "gps_point"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "submission_time",
                    "uuid",
                    "system",
                    "data_well",
                    "modified_data_well",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(ODK_waterbody)
class ODKWaterbodyAdmin(admin.ModelAdmin):
    list_display = [
        "waterbody_id",
        "beneficiary_settlement",
        "block_name",
        "plan_id",
        "plan_name",
        "water_structure_type",
        "household_benefitted",
        "who_manages",
        "submission_time",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = [
        "block_name",
        "water_structure_type",
        "who_manages",
        "need_maintenance",
        "status_re",
        "plan_id",
        "plan_name",
        "is_moderated",
        "is_deleted",
    ]
    search_fields = [
        "waterbody_id",
        "beneficiary_settlement",
        "block_name",
        "beneficiary_contact",
        "plan_name",
    ]
    readonly_fields = [
        "uuid",
        "system",
        "gps_point",
        "water_structure_dimension",
        "data_before_moderation",
        "modified_data_waterbody",
    ]
    ordering = ["-submission_time"]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "waterbody_id",
                    "beneficiary_settlement",
                    "block_name",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        (
            "Structure Details",
            {
                "fields": (
                    "water_structure_type",
                    "water_structure_other",
                    "water_structure_dimension",
                )
            },
        ),
        (
            "Management",
            {
                "fields": (
                    "who_manages",
                    "specify_other_manager",
                    "owner",
                    "identified_by",
                )
            },
        ),
        (
            "Usage",
            {
                "fields": (
                    "household_benefitted",
                    "caste_who_uses",
                    "beneficiary_contact",
                )
            },
        ),
        ("Status", {"fields": ("need_maintenance", "status_re")}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "waterbody_demand_status",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Location",
            {
                "fields": ("latitude", "longitude", "gps_point"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "submission_time",
                    "uuid",
                    "system",
                    "data_waterbody",
                    "modified_data_waterbody",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(ODK_groundwater)
class ODKGroundwaterAdmin(admin.ModelAdmin):
    list_display = [
        "recharge_structure_id",
        "beneficiary_settlement",
        "block_name",
        "plan_id",
        "plan_name",
        "work_type",
        "submission_time",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = [
        "block_name",
        "work_type",
        "status_re",
        "plan_id",
        "plan_name",
        "is_moderated",
        "is_deleted",
    ]
    search_fields = [
        "recharge_structure_id",
        "beneficiary_settlement",
        "block_name",
        "plan_name",
    ]
    readonly_fields = [
        "uuid",
        "system",
        "gps_point",
        "work_dimensions",
        "data_before_moderation",
        "modified_data_groundwater",
    ]
    ordering = ["-submission_time"]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "recharge_structure_id",
                    "beneficiary_settlement",
                    "block_name",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        ("Work Details", {"fields": ("work_type", "work_dimensions")}),
        ("Status", {"fields": ("status_re",)}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "recharge_structure_demand_status",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Location",
            {
                "fields": ("latitude", "longitude", "gps_point"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "submission_time",
                    "uuid",
                    "system",
                    "data_groundwater",
                    "modified_data_groundwater",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(ODK_agri)
class ODKAgriAdmin(admin.ModelAdmin):
    list_display = [
        "irrigation_work_id",
        "beneficiary_settlement",
        "block_name",
        "plan_id",
        "plan_name",
        "work_type",
        "submission_time",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = [
        "block_name",
        "work_type",
        "status_re",
        "plan_id",
        "plan_name",
        "is_moderated",
        "is_deleted",
    ]
    search_fields = [
        "irrigation_work_id",
        "beneficiary_settlement",
        "block_name",
        "plan_name",
    ]
    readonly_fields = [
        "uuid",
        "system",
        "gps_point",
        "work_dimensions",
        "data_before_moderation",
        "modified_data_agri",
    ]
    ordering = ["-submission_time"]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "irrigation_work_id",
                    "beneficiary_settlement",
                    "block_name",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        ("Work Details", {"fields": ("work_type", "work_dimensions")}),
        ("Status", {"fields": ("status_re",)}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "irrigation_work_demand_status",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Location",
            {
                "fields": ("latitude", "longitude", "gps_point"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "submission_time",
                    "uuid",
                    "system",
                    "data_agri",
                    "modified_data_agri",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(ODK_crop)
class ODKCropAdmin(admin.ModelAdmin):
    list_display = [
        "crop_grid_id",
        "beneficiary_settlement",
        "plan_id",
        "plan_name",
        "land_classification",
        "irrigation_source",
        "submission_time",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = [
        "land_classification",
        "irrigation_source",
        "status_re",
        "plan_id",
        "plan_name",
        "is_moderated",
        "is_deleted",
    ]
    search_fields = ["crop_grid_id", "beneficiary_settlement", "plan_name"]
    readonly_fields = [
        "uuid",
        "system",
        "data_before_moderation",
        "modified_data_crop",
    ]
    ordering = ["-submission_time"]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "crop_grid_id",
                    "beneficiary_settlement",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        (
            "Land and Irrigation",
            {
                "fields": (
                    "land_classification",
                    "irrigation_source",
                    "agri_productivity",
                )
            },
        ),
        (
            "Cropping Patterns",
            {
                "fields": (
                    "cropping_patterns_kharif",
                    "cropping_patterns_rabi",
                    "cropping_patterns_zaid",
                )
            },
        ),
        ("Status", {"fields": ("status_re",)}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "crop_pattern_demand_status",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "submission_time",
                    "uuid",
                    "system",
                    "data_crop",
                    "modified_data_crop",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(ODK_livelihood)
class ODKLivelihoodAdmin(admin.ModelAdmin):
    list_display = [
        "livelihood_id",
        "beneficiary_settlement",
        "block_name",
        "plan_id",
        "plan_name",
        "livestock_development",
        "fisheries",
        "submission_time",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = [
        "block_name",
        "livestock_development",
        "fisheries",
        "common_asset",
        "status_re",
        "plan_id",
        "plan_name",
        "is_moderated",
        "is_deleted",
    ]
    search_fields = [
        "beneficiary_settlement",
        "block_name",
        "beneficiary_contact",
        "plan_name",
    ]
    readonly_fields = [
        "livelihood_id",
        "uuid",
        "system",
        "gps_point",
        "data_before_moderation",
        "modified_data_livelihood",
    ]
    ordering = ["-submission_time"]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "livelihood_id",
                    "beneficiary_settlement",
                    "block_name",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        (
            "Livelihood Activities",
            {"fields": ("livestock_development", "fisheries", "common_asset")},
        ),
        ("Contact", {"fields": ("beneficiary_contact",)}),
        ("Status", {"fields": ("status_re",)}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "livelihood_demand_status",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Location",
            {
                "fields": ("latitude", "longitude", "gps_point"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "submission_time",
                    "uuid",
                    "system",
                    "data_livelihood",
                    "modified_data_livelihood",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(GW_maintenance)
class GWMaintenanceAdmin(admin.ModelAdmin):
    list_display = [
        "gw_maintenance_id",
        "work_id",
        "corresponding_work_id",
        "plan_name",
        "status_re",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = ["status_re", "plan_id", "plan_name", "is_moderated", "is_deleted"]
    search_fields = ["work_id", "corresponding_work_id", "plan_name", "uuid"]
    readonly_fields = [
        "gw_maintenance_id",
        "uuid",
        "data_before_moderation",
        "modified_data_gw_maintenance",
    ]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "gw_maintenance_id",
                    "work_id",
                    "corresponding_work_id",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        ("Status", {"fields": ("status_re", "recharge_structure_maintenance_status")}),
        ("Location", {"fields": ("latitude", "longitude")}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "uuid",
                    "data_gw_maintenance",
                    "modified_data_gw_maintenance",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(SWB_RS_maintenance)
class SWBRSMaintenanceAdmin(admin.ModelAdmin):
    list_display = [
        "swb_rs_maintenance_id",
        "work_id",
        "corresponding_work_id",
        "plan_name",
        "status_re",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = ["status_re", "plan_id", "plan_name", "is_moderated", "is_deleted"]
    search_fields = ["work_id", "corresponding_work_id", "plan_name", "uuid"]
    readonly_fields = [
        "swb_rs_maintenance_id",
        "uuid",
        "data_before_moderation",
        "modified_data_swb_rs_maintenance",
    ]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "swb_rs_maintenance_id",
                    "work_id",
                    "corresponding_work_id",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        ("Status", {"fields": ("status_re", "swb_rs_maintenance_status")}),
        ("Location", {"fields": ("latitude", "longitude")}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "uuid",
                    "data_swb_rs_maintenance",
                    "modified_data_swb_rs_maintenance",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(SWB_maintenance)
class SWBMaintenanceAdmin(admin.ModelAdmin):
    list_display = [
        "swb_maintenance_id",
        "work_id",
        "corresponding_work_id",
        "plan_name",
        "status_re",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = ["status_re", "plan_id", "plan_name", "is_moderated", "is_deleted"]
    search_fields = ["work_id", "corresponding_work_id", "plan_name", "uuid"]
    readonly_fields = [
        "swb_maintenance_id",
        "uuid",
        "data_before_moderation",
        "modified_data_swb_maintenance",
    ]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "swb_maintenance_id",
                    "work_id",
                    "corresponding_work_id",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        ("Status", {"fields": ("status_re", "swb_maintenance_status")}),
        ("Location", {"fields": ("latitude", "longitude")}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "uuid",
                    "data_swb_maintenance",
                    "modified_data_swb_maintenance",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(Agri_maintenance)
class AgriMaintenanceAdmin(admin.ModelAdmin):
    list_display = [
        "agri_maintenance_id",
        "work_id",
        "corresponding_work_id",
        "plan_name",
        "status_re",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = ["status_re", "plan_id", "plan_name", "is_moderated", "is_deleted"]
    search_fields = ["work_id", "corresponding_work_id", "plan_name", "uuid"]
    readonly_fields = [
        "agri_maintenance_id",
        "uuid",
        "data_before_moderation",
        "modified_data_agri_maintenance",
    ]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "agri_maintenance_id",
                    "work_id",
                    "corresponding_work_id",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        (
            "Status",
            {"fields": ("status_re", "irrigation_structure_maintenance_status")},
        ),
        ("Location", {"fields": ("latitude", "longitude")}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "uuid",
                    "data_agri_maintenance",
                    "modified_data_agri_maintenance",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(ODK_agrohorticulture)
class ODKAgrohorticultureAdmin(admin.ModelAdmin):
    list_display = [
        "agrohorticulture_id",
        "plan_name",
        "status_re",
        "is_moderated",
        "is_deleted",
    ]
    list_filter = ["status_re", "plan_id", "plan_name", "is_moderated", "is_deleted"]
    search_fields = ["agrohorticulture_id", "plan_name", "uuid"]
    readonly_fields = [
        "agrohorticulture_id",
        "uuid",
        "data_before_moderation",
        "modified_data_agohorticulture",
    ]
    ordering = ["-agrohorticulture_id"]

    fieldsets = (
        (
            "Basic Information",
            {
                "fields": (
                    "agrohorticulture_id",
                    "plan_id",
                    "plan_name",
                )
            },
        ),
        ("Status", {"fields": ("status_re", "agrohorticulture_demand_status")}),
        ("Location", {"fields": ("latitude", "longitude")}),
        (
            "Moderation",
            {
                "fields": (
                    "is_moderated",
                    "moderated_at",
                    "moderated_by",
                    "moderation_reason",
                    "moderation_bookmark",
                    "data_before_moderation",
                ),
            },
        ),
        (
            "Soft Delete",
            {
                "fields": ("is_deleted", "deleted_at", "deleted_by"),
                "classes": ("collapse",),
            },
        ),
        (
            "Metadata",
            {
                "fields": (
                    "uuid",
                    "data_agohorticulture",
                    "modified_data_agohorticulture",
                ),
                "classes": ("collapse",),
            },
        ),
    )


@admin.register(Overpass_Block_Details)
class OverpassBlockDetailsAdmin(admin.ModelAdmin):
    list_display = [
        "block_details_id",
        "location",
        "has_overpass_response",
    ]
    search_fields = ["location", "block_details_id"]
    ordering = ["-block_details_id"]

    def has_overpass_response(self, obj):
        return obj.overpass_response is not None

    has_overpass_response.boolean = True
    has_overpass_response.short_description = "Has Response"

    fieldsets = (
        (
            "Basic Information",
            {"fields": ("location",)},
        ),
        (
            "Overpass Response Data",
            {
                "fields": ("overpass_response",),
                "classes": ("collapse",),
            },
        ),
    )


class DPRStatusHistoryInline(admin.TabularInline):
    model = DPRStatusHistory
    extra = 0
    can_delete = False
    readonly_fields = ["old_status", "new_status", "changed_by", "changed_at", "source"]
    ordering = ["-changed_at", "-id"]

    def has_add_permission(self, request, obj=None):
        return False


@admin.register(DPRStatusHistory)
class DPRStatusHistoryAdmin(admin.ModelAdmin):
    list_display = [
        "id",
        "report",
        "old_status",
        "new_status",
        "changed_by",
        "source",
        "changed_at",
    ]
    list_filter = ["source", "old_status", "new_status", "changed_at"]
    search_fields = ["report__plan_name", "report__plan_id__plan", "changed_by__email"]
    readonly_fields = [
        "report",
        "old_status",
        "new_status",
        "changed_by",
        "source",
        "changed_at",
    ]
    ordering = ["-changed_at", "-id"]

    def has_add_permission(self, request):
        return False


@admin.register(DPR_Report)
class DPRReportAdmin(admin.ModelAdmin):
    list_display = [
        "dpr_report_id",
        "plan_id__id",
        "plan_name",
        "organization_name",
        "project_name",
        "generation_status",
        "review_status",
        "status",
        "dpr_generated_at",
        "created_at",
        "s3_link",
    ]
    list_filter = [
        "generation_status",
        "review_status",
        "status",
        "created_at",
        "dpr_generated_at",
        "plan_id__organization",
    ]
    search_fields = ["plan_name", "plan_id__plan", "plan_id__organization__name", "plan_id__project__name"]
    readonly_fields = [
        "dpr_report_id",
        "status",
        "created_at",
        "dpr_generated_at",
        "s3_link_display",
    ]
    inlines = [DPRStatusHistoryInline]
    ordering = ["-created_at"]
    date_hierarchy = "created_at"

    def save_model(self, request, obj, form, change):
        old_review_status = None
        if change and obj.pk:
            old_review_status = (
                DPR_Report.objects.filter(pk=obj.pk)
                .values_list("review_status", flat=True)
                .first()
            )
        review_changed = old_review_status != obj.review_status
        if review_changed:
            obj.last_updated_at = timezone.now()
            obj.last_updated_by = request.user
        super().save_model(request, obj, form, change)
        if review_changed:
            DPRStatusHistory.objects.create(
                report=obj,
                old_status=old_review_status,
                new_status=obj.review_status,
                changed_by=request.user,
                source="admin",
            )

    def s3_link(self, obj):
        if obj.dpr_report_s3_url:
            return format_html(
                '<a href="{}" target="_blank">Download</a>', obj.dpr_report_s3_url
            )
        return "-"

    s3_link.short_description = "S3 Link"

    def s3_link_display(self, obj):
        if obj.dpr_report_s3_url:
            return format_html(
                '<a href="{}" target="_blank" style="word-break: break-all;">{}</a>',
                obj.dpr_report_s3_url,
                obj.dpr_report_s3_url,
            )
        return "-"

    s3_link_display.short_description = "S3 URL"

    def organization_name(self, obj):
        try:
            return obj.plan_id.organization.name
        except AttributeError:
            return "-"

    organization_name.short_description = "Organization"
    organization_name.admin_order_field = "plan_id__organization__name"

    def project_name(self, obj):
        try:
            return obj.plan_id.project.name
        except AttributeError:
            return "-"

    project_name.short_description = "Project"
    project_name.admin_order_field = "plan_id__project__name"

    fieldsets = (
        (
            "Plan Information",
            {
                "fields": ("plan_id", "plan_name"),
            },
        ),
        (
            "DPR Details",
            {
                "fields": (
                    "generation_status",
                    "review_status",
                    "status",
                    "s3_link_display",
                    "dpr_generated_at",
                ),
            },
        ),
        (
            "Audit",
            {
                "fields": (
                    "created_at",
                    "created_by",
                    "last_updated_at",
                    "last_updated_by",
                ),
                "classes": ("collapse",),
            },
        ),
    )
