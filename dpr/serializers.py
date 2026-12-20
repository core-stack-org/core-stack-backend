from rest_framework import serializers


def _extract_attr(obj, key, default=None):
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _serializer_location_codes(
    obj,
    *,
    entity_type,
    id_field=None,
    name_field=None,
    precise=False,
):
    lat = _extract_attr(obj, "latitude")
    lon = _extract_attr(obj, "longitude")
    if lat is None or lon is None:
        return None
    try:
        lat_f = float(lat)
        lon_f = float(lon)
    except (TypeError, ValueError):
        return None

    from utilities.location_codes import build_point_location_codes

    return build_point_location_codes(
        lat_f,
        lon_f,
        entity_type=entity_type,
        entity_id=_extract_attr(obj, id_field) if id_field else None,
        entity_name=_extract_attr(obj, name_field) if name_field else None,
        state=_extract_attr(obj, "state"),
        district=_extract_attr(obj, "district"),
        tehsil=_extract_attr(obj, "tehsil") or _extract_attr(obj, "block_name"),
        village=_extract_attr(obj, "village_name")
        or _extract_attr(obj, "beneficiary_settlement"),
        precise=precise,
    )


class DPRSummarySerializer(serializers.Serializer):
    plan_id = serializers.IntegerField()
    sections = serializers.DictField()


class TeamDetailsSerializer(serializers.Serializer):
    organization = serializers.CharField(allow_null=True)
    project = serializers.CharField(allow_null=True)
    plan = serializers.CharField()
    facilitator = serializers.CharField(allow_null=True)
    process = serializers.CharField()


class VillageBriefSerializer(serializers.Serializer):
    village_name = serializers.CharField()
    gram_panchayat = serializers.CharField()
    tehsil = serializers.CharField(allow_null=True)
    district = serializers.CharField(allow_null=True)
    state = serializers.CharField(allow_null=True)
    total_settlements = serializers.IntegerField()
    latitude = serializers.FloatField(allow_null=True)
    longitude = serializers.FloatField(allow_null=True)
    location_codes = serializers.SerializerMethodField()

    def get_location_codes(self, obj):
        return _serializer_location_codes(
            obj,
            entity_type="village",
            name_field="village_name",
        )


class SettlementSerializer(serializers.Serializer):
    settlement_id = serializers.CharField()
    settlement_name = serializers.CharField()
    number_of_households = serializers.IntegerField()
    settlement_type = serializers.CharField(allow_null=True)
    caste_group_detail = serializers.CharField(allow_null=True)
    caste_counts = serializers.DictField(child=serializers.CharField(allow_null=True))
    marginal_farmers = serializers.CharField(allow_null=True)
    nrega_job_applied = serializers.IntegerField()
    nrega_job_card = serializers.IntegerField()
    nrega_work_days = serializers.IntegerField()
    nrega_past_work = serializers.CharField(allow_null=True)
    nrega_demand = serializers.CharField(allow_null=True)
    nrega_issues = serializers.CharField(allow_null=True)
    latitude = serializers.FloatField(allow_null=True)
    longitude = serializers.FloatField(allow_null=True)
    location_codes = serializers.SerializerMethodField()

    def get_location_codes(self, obj):
        return _serializer_location_codes(
            obj,
            entity_type="settlement",
            id_field="settlement_id",
            name_field="settlement_name",
            precise=True,
        )


class CropSerializer(serializers.Serializer):
    crop_grid_id = serializers.CharField()
    beneficiary_settlement = serializers.CharField()
    irrigation_source = serializers.CharField(allow_null=True)
    land_classification = serializers.CharField(allow_null=True)
    kharif_crops = serializers.CharField(allow_null=True)
    kharif_acres = serializers.FloatField(allow_null=True)
    rabi_crops = serializers.CharField(allow_null=True)
    rabi_acres = serializers.FloatField(allow_null=True)
    zaid_crops = serializers.CharField(allow_null=True)
    zaid_acres = serializers.FloatField(allow_null=True)
    cropping_intensity = serializers.CharField(allow_null=True)


class LivestockSerializer(serializers.Serializer):
    settlement_id = serializers.CharField()
    settlement_name = serializers.CharField()
    goats = serializers.CharField(allow_null=True)
    sheep = serializers.CharField(allow_null=True)
    cattle = serializers.CharField(allow_null=True)
    piggery = serializers.CharField(allow_null=True)
    poultry = serializers.CharField(allow_null=True)


class WellSerializer(serializers.Serializer):
    well_id = serializers.CharField()
    beneficiary_settlement = serializers.CharField()
    well_type = serializers.CharField(allow_null=True)
    owner = serializers.CharField(allow_null=True)
    beneficiary_name = serializers.CharField(allow_null=True)
    beneficiary_father_name = serializers.CharField(allow_null=True)
    water_availability = serializers.CharField(allow_null=True)
    households_benefitted = serializers.IntegerField()
    caste_uses = serializers.CharField(allow_null=True)
    well_usage = serializers.CharField(allow_null=True)
    need_maintenance = serializers.CharField(allow_null=True)
    repair_activities = serializers.CharField(allow_null=True)
    latitude = serializers.FloatField()
    longitude = serializers.FloatField()
    location_codes = serializers.SerializerMethodField()

    def get_location_codes(self, obj):
        return _serializer_location_codes(
            obj,
            entity_type="well",
            id_field="well_id",
            precise=True,
        )


class WaterbodySerializer(serializers.Serializer):
    waterbody_id = serializers.CharField()
    beneficiary_settlement = serializers.CharField()
    owner = serializers.CharField(allow_null=True)
    beneficiary_name = serializers.CharField(allow_null=True)
    beneficiary_father_name = serializers.CharField(allow_null=True)
    who_manages = serializers.CharField(allow_null=True)
    caste_who_uses = serializers.CharField(allow_null=True)
    households_benefitted = serializers.IntegerField()
    water_structure_type = serializers.CharField(allow_null=True)
    usage = serializers.CharField(allow_null=True)
    need_maintenance = serializers.CharField(allow_null=True)
    repair_activities = serializers.CharField(allow_null=True)
    latitude = serializers.FloatField()
    longitude = serializers.FloatField()
    location_codes = serializers.SerializerMethodField()

    def get_location_codes(self, obj):
        return _serializer_location_codes(
            obj,
            entity_type="waterbody_structure",
            id_field="waterbody_id",
            precise=True,
        )


class MaintenanceSerializer(serializers.Serializer):
    id = serializers.IntegerField()
    demand_type = serializers.CharField(allow_null=True)
    beneficiary_settlement = serializers.CharField(allow_null=True)
    beneficiary_name = serializers.CharField(allow_null=True)
    beneficiary_father_name = serializers.CharField(allow_null=True)
    structure_type = serializers.CharField(allow_null=True)
    repair_activities = serializers.CharField(allow_null=True)
    latitude = serializers.FloatField()
    longitude = serializers.FloatField()
    resource_type = serializers.CharField()
    status = serializers.CharField()
    location_codes = serializers.SerializerMethodField()

    def get_location_codes(self, obj):
        return _serializer_location_codes(
            obj,
            entity_type="maintenance",
            id_field="id",
            precise=True,
        )


class NRMWorkSerializer(serializers.Serializer):
    id = serializers.CharField()
    work_category = serializers.CharField()
    demand_type = serializers.CharField(allow_null=True)
    work_demand = serializers.CharField(allow_null=True)
    beneficiary_settlement = serializers.CharField(allow_null=True)
    beneficiary_name = serializers.CharField(allow_null=True)
    gender = serializers.CharField(allow_null=True)
    beneficiary_father_name = serializers.CharField(allow_null=True)
    latitude = serializers.FloatField()
    longitude = serializers.FloatField()
    resource_type = serializers.CharField()
    status = serializers.CharField()
    location_codes = serializers.SerializerMethodField()

    def get_location_codes(self, obj):
        return _serializer_location_codes(
            obj,
            entity_type="groundwater_structure",
            id_field="id",
            precise=True,
        )


class StatusTrackingByPlanSerializer(serializers.Serializer):
    plan_id = serializers.IntegerField()
    plan_name = serializers.CharField()
    organization = serializers.CharField(allow_null=True)
    state = serializers.CharField(allow_null=True)
    district = serializers.CharField(allow_null=True)
    block = serializers.CharField(allow_null=True)
    totals = serializers.DictField()


class LivelihoodSerializer(serializers.Serializer):
    id = serializers.CharField()
    livelihood_work = serializers.CharField()
    demand_type = serializers.CharField(allow_null=True)
    work_demand = serializers.CharField(allow_null=True)
    beneficiary_settlement = serializers.CharField(allow_null=True)
    beneficiary_name = serializers.CharField(allow_null=True)
    gender = serializers.CharField(allow_null=True)
    beneficiary_father_name = serializers.CharField(allow_null=True)
    total_acres = serializers.CharField(allow_null=True)
    latitude = serializers.FloatField(allow_null=True)
    longitude = serializers.FloatField(allow_null=True)
    resource_type = serializers.CharField()
    status = serializers.CharField()
    location_codes = serializers.SerializerMethodField()

    def get_location_codes(self, obj):
        return _serializer_location_codes(
            obj,
            entity_type="livelihood",
            id_field="id",
            precise=True,
        )
