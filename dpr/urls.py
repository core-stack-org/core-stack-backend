from django.urls import path

from . import api
from . import views

urlpatterns = [
    path(
        "dpr_data/report-status-summary/",
        api.dpr_report_status_summary,
        name="dpr_report_status_summary",
    ),
    path(
        "dpr_data/status-tracking/",
        api.dpr_global_status_tracking,
        name="dpr_global_status_tracking",
    ),
    path(
        "dpr_data/status-tracking-by-plan/",
        api.dpr_status_tracking_by_plan,
        name="dpr_status_tracking_by_plan",
    ),
    path(
        "dpr_data/demands-dashboard/",
        api.dpr_demands_dashboard,
        name="dpr_demands_dashboard",
    ),
    path("generate_dpr/", api.generate_dpr, name="generate_dpr"),
    path("generate_mws_report/", api.generate_mws_report, name="generate_mws_report"),
    path(
        "generate_resource_report/",
        api.generate_resource_report,
        name="generate_resource_report",
    ),
    path("download_report/", api.download_report, name="download_report"),
    path(
        "generate_tehsil_report/",
        api.generate_tehsil_report,
        name="generate_tehsil_report",
    ),
    path(
        "tehsil_report_status/",
        api.tehsil_report_status,
        name="tehsil_report_status",
    ),
    path(
        "generate_tehsil_patterns_data/",
        api.generate_tehsil_patterns_data,
        name="generate_tehsil_patterns_data",
    ),
    path(
        "generate_village_report/",
        api.generate_village_report,
        name="generate_village_report",
    ),
    # DPR Data API
    path("dpr_data/<int:plan_id>/summary/", api.dpr_summary, name="dpr_summary"),
    path(
        "dpr_data/<int:plan_id>/team-details/",
        api.dpr_team_details,
        name="dpr_team_details",
    ),
    path(
        "dpr_data/<int:plan_id>/village-brief/",
        api.dpr_village_brief,
        name="dpr_village_brief",
    ),
    path(
        "dpr_data/<int:plan_id>/settlements/",
        api.dpr_settlements,
        name="dpr_settlements",
    ),
    path("dpr_data/<int:plan_id>/crops/", api.dpr_crops, name="dpr_crops"),
    path("dpr_data/<int:plan_id>/livestock/", api.dpr_livestock, name="dpr_livestock"),
    path("dpr_data/<int:plan_id>/wells/", api.dpr_wells, name="dpr_wells"),
    path(
        "dpr_data/<int:plan_id>/waterbodies/",
        api.dpr_waterbodies,
        name="dpr_waterbodies",
    ),
    path(
        "dpr_data/<int:plan_id>/maintenance/",
        api.dpr_maintenance,
        name="dpr_maintenance",
    ),
    path("dpr_data/<int:plan_id>/nrm-works/", api.dpr_nrm_works, name="dpr_nrm_works"),
    path(
        "dpr_data/<int:plan_id>/livelihood/", api.dpr_livelihood, name="dpr_livelihood"
    ),
    path(
        "dpr_data/<int:plan_id>/status-tracking/",
        api.dpr_status_tracking,
        name="dpr_status_tracking",
    ),
    path(
        "dpr_data/<int:plan_id>/demand-status/",
        api.dpr_update_demand_status,
        name="dpr_update_demand_status",
    ),
    path(
        "dpr_data/<int:plan_id>/report-status/",
        api.dpr_report_status,
        name="dpr_report_status",
    ),
    path("yuktdhara_data/", api.export_yuktdhara, name="yuktdhara_data"),
    path(
        "dpr_data/export_plans_csv/",
        api.export_plans_csv,
        name="dpr_export_plans_csv",
    ),
]
