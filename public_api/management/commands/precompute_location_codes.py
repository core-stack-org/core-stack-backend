"""Management command to precompute and backfill OLC & DIGIPIN codes across CoRE Stack."""

from django.core.management.base import BaseCommand

from public_api.location_code_service import (
    precompute_tehsil_location_codes,
    process_geography_demand_queue,
)
from utilities.location_codes import encode_digipin, encode_olc, parse_location_code_input


class Command(BaseCommand):
    help = (
        "Precompute multi-resolution Open Location Codes (OLC) and DIGIPINs for "
        "tehsil/MWS/village/waterbody layers, drain the demand-driven precompute "
        "queue, and backfill indexed code columns on Django models."
    )

    def add_arguments(self, parser):
        parser.add_argument("--state", default=None, help="Target state name.")
        parser.add_argument("--district", default=None, help="Target district name.")
        parser.add_argument("--tehsil", default=None, help="Target tehsil/block name.")
        parser.add_argument(
            "--all-soi-tehsils",
            action="store_true",
            help="Precompute location codes for all active TehsilSOI entries.",
        )
        parser.add_argument(
            "--process-demand-queue",
            action="store_true",
            help="Process queued GeographyPrecomputeRequest entries ordered by demand.",
        )
        parser.add_argument(
            "--backfill-models",
            action="store_true",
            help="Backfill olc_code and digipin_code on PlanApp, DPR ODK models, "
            "WaterbodiesDesiltingLog, and Commons Connect Item records.",
        )
        parser.add_argument(
            "--max-items",
            type=int,
            default=100,
            help="Maximum items to process from the demand queue or SOI tehsil list.",
        )

    def handle(self, *args, **options):
        did_work = False

        if options["state"] and options["district"] and options["tehsil"]:
            did_work = True
            stats = precompute_tehsil_location_codes(
                options["state"], options["district"], options["tehsil"]
            )
            self.stdout.write(
                self.style.SUCCESS(
                    f"Precomputed {stats['state']}/{stats['district']}/{stats['tehsil']}: "
                    f"tehsil={stats['tehsil_indexed']}, mws={stats['mws_indexed']}, "
                    f"villages={stats['villages_indexed']}, waterbodies={stats['waterbodies_indexed']}"
                )
            )

        if options["process_demand_queue"]:
            did_work = True
            summary = process_geography_demand_queue(max_items=options["max_items"])
            self.stdout.write(
                self.style.SUCCESS(
                    f"Processed {summary['processed_count']} queued geography precompute requests."
                )
            )

        if options["all_soi_tehsils"]:
            did_work = True
            from geoadmin.models import TehsilSOI

            qs = TehsilSOI.objects.select_related("district__state").filter(
                active_status=True
            )[: options["max_items"]]
            count = 0
            for teh in qs:
                precompute_tehsil_location_codes(
                    teh.district.state.state_name,
                    teh.district.district_name,
                    teh.tehsil_name,
                )
                count += 1
            self.stdout.write(
                self.style.SUCCESS(f"Precomputed location codes for {count} active SOI tehsils.")
            )

        if options["backfill_models"]:
            did_work = True
            updated = self._backfill_db_models()
            self.stdout.write(
                self.style.SUCCESS(f"Backfilled location codes across DB models: {updated}")
            )

        if not did_work:
            self.stdout.write(
                "No action flag provided. Use --state/--district/--tehsil, "
                "--process-demand-queue, --all-soi-tehsils, or --backfill-models."
            )

    def _backfill_db_models(self) -> dict[str, int]:
        from community_engagement.models import Item as CommonsItem
        from dpr.models import (
            Agri_maintenance,
            GW_maintenance,
            ODK_agri,
            ODK_agrohorticulture,
            ODK_crop,
            ODK_groundwater,
            ODK_livelihood,
            ODK_settlement,
            ODK_waterbody,
            ODK_well,
            SWB_RS_maintenance,
            SWB_maintenance,
        )
        from plans.models import PlanApp
        from waterrejuvenation.models import WaterbodiesDesiltingLog

        counts: dict[str, int] = {}

        def _backfill_latlon_model(model_cls, lat_attr="latitude", lon_attr="longitude"):
            updated = 0
            try:
                qs = (
                    model_cls.objects.filter(olc_code__isnull=True)
                    .exclude(**{f"{lat_attr}__isnull": True})
                    .exclude(**{f"{lon_attr}__isnull": True})
                    .only("pk", lat_attr, lon_attr, "olc_code", "digipin_code")
                )
                for obj in qs.iterator(chunk_size=500):
                    try:
                        lat = float(getattr(obj, lat_attr))
                        lon = float(getattr(obj, lon_attr))
                        obj.olc_code = encode_olc(lat, lon, code_length=10)
                        obj.digipin_code = encode_digipin(lat, lon, level=10, strict=False)
                        obj.save(update_fields=["olc_code", "digipin_code"])
                        updated += 1
                    except Exception:
                        continue
            except Exception:
                counts[model_cls.__name__] = 0
                return
            counts[model_cls.__name__] = updated

        _backfill_latlon_model(PlanApp)
        _backfill_latlon_model(WaterbodiesDesiltingLog, lat_attr="lat", lon_attr="lon")
        for dpr_cls in (
            ODK_settlement,
            ODK_well,
            ODK_waterbody,
            ODK_groundwater,
            ODK_agri,
            ODK_crop,
            ODK_livelihood,
            GW_maintenance,
            SWB_RS_maintenance,
            SWB_maintenance,
            Agri_maintenance,
            ODK_agrohorticulture,
        ):
            _backfill_latlon_model(dpr_cls)

        # Commons Connect Item parses JSON / string coordinates
        cc_updated = 0
        for item in CommonsItem.objects.filter(olc_code__isnull=True).exclude(
            coordinates__isnull=True
        ).exclude(coordinates=""):
            try:
                item.populate_location_codes_from_coordinates()
                if item.olc_code:
                    item.save(update_fields=["olc_code", "digipin_code"])
                    cc_updated += 1
            except Exception:
                continue
        counts["CommonsItem"] = cc_updated
        return counts
