import calendar

from django.conf import settings
from django.utils import timezone

from nrm_app.celery import app
from utilities.logger import setup_logger
from utilities.mailutils import send_email

from .reports import (
    generate_dpr_demand_overview_csv,
    generate_plan_details_csv,
    generate_resource_demand_status_csv,
    generate_summary_csv,
)

logger = setup_logger(__name__)


@app.task(bind=True, name="plans.send_monthly_plan_report")
def send_monthly_plan_report(self, force=False):
    now = timezone.now()
    _, last_day = calendar.monthrange(now.year, now.month)
    if not force and now.day != last_day:
        logger.info(f"Not last day of month ({now.day}/{last_day}), skipping.")
        return {"status": "skipped", "reason": "not_last_day"}

    recipients = getattr(settings, "PLAN_REPORT_RECIPIENTS", [])
    if not recipients:
        logger.warning("PLAN_REPORT_RECIPIENTS not configured, skipping.")
        return {"status": "skipped", "reason": "no_recipients"}

    month_label = now.strftime("%B %Y")
    logger.info(f"Generating monthly plan report for {month_label}")

    details_csv = generate_plan_details_csv(now)
    summary_csv = generate_summary_csv(now)
    dpr_demand_overview_csv = generate_dpr_demand_overview_csv(now)
    resource_demand_status_csv = generate_resource_demand_status_csv(now)
    suffix = now.strftime("%b_%Y").lower()

    send_email(
        subject=f"Monthly Plan Report - {month_label}",
        text_body=(
            f"Please find attached the monthly plan report for {month_label}.\n\n"
            f"1. Plan Details - Complete list of all plans\n"
            f"2. Summary - Overview with organization-level breakdown\n"
            f"3. DPR & Demand Overview - DPR review/approval and demand-type counts for the month\n"
            f"4. Resource & Demand Status - per-type status counts for the month\n"
        ),
        to_emails=recipients,
        attachments=[
            {
                "filename": f"plan_details_{suffix}.csv",
                "content": details_csv,
                "mimetype": "text/csv",
            },
            {
                "filename": f"plan_summary_{suffix}.csv",
                "content": summary_csv,
                "mimetype": "text/csv",
            },
            {
                "filename": f"dpr_demand_overview_{suffix}.csv",
                "content": dpr_demand_overview_csv,
                "mimetype": "text/csv",
            },
            {
                "filename": f"resource_demand_status_{suffix}.csv",
                "content": resource_demand_status_csv,
                "mimetype": "text/csv",
            },
        ],
    )

    logger.info(f"Monthly plan report sent to {', '.join(recipients)}")
    return {"status": "sent", "month": month_label, "recipients": recipients}


@app.task(bind=True, name="plans.fill_plan_coordinates_task")
def fill_plan_coordinates_task(self, force=False, upgrade_approx=True):
    """
    Periodic task that backfills missing PlanApp coordinates through the 4-tier
    cascade (ODK GPS -> village polygon -> GP centroid -> tehsil centroid) and
    upgrades approximate pins to `odk_gps` once field submissions arrive.
    """
    from .coordinate_backfill import backfill_plan_coordinates

    stats = backfill_plan_coordinates(
        dry_run=False,
        force=force,
        upgrade_approx=upgrade_approx,
    )
    logger.info("fill_plan_coordinates_task completed: %s", stats)
    return {"status": "success", **stats}
