from rest_framework import serializers

from .models import PlanApp


class PlanAppSerializer(serializers.ModelSerializer):
    """
    Serializer for watershed plans with basic information
    """

    project_name = serializers.SerializerMethodField()
    organization_name = serializers.SerializerMethodField()
    created_by_name = serializers.SerializerMethodField()
    location_codes = serializers.SerializerMethodField()

    class Meta:
        model = PlanApp
        fields = [
            "id",
            "plan",
            "state_soi",
            "district_soi",
            "tehsil_soi",
            "village_name",
            "gram_panchayat",
            "gp",
            "facilitator_name",
            "organization",
            "organization_name",
            "project",
            "project_name",
            "created_by",
            "created_by_name",
            "created_at",
            "updated_at",
            "enabled",
            "is_completed",
            "is_dpr_generated",
            "is_dpr_reviewed",
            "is_dpr_approved",
            "latitude",
            "longitude",
            "olc_code",
            "digipin_code",
            "location_codes",
        ]
        read_only_fields = [
            "id",
            "created_by",
            "created_at",
            "updated_at",
            "organization",
            "olc_code",
            "digipin_code",
            "location_codes",
        ]

    def get_project_name(self, obj):
        """
        Get the project name
        """
        if obj.project:
            return obj.project.name
        return None

    def get_organization_name(self, obj):
        """
        Get the organization name
        """
        if obj.organization:
            return obj.organization.name
        return None

    def get_created_by_name(self, obj):
        if obj.created_by:
            return (
                f"{obj.created_by.first_name} {obj.created_by.last_name}".strip()
                or obj.created_by.username
            )
        return None

    def get_location_codes(self, obj):
        if obj.latitude is None or obj.longitude is None:
            return None
        from public_api.location_code_service import build_point_codes_with_admin

        return build_point_codes_with_admin(
            float(obj.latitude),
            float(obj.longitude),
            admin_details={
                "State": obj.state_soi.state_name if obj.state_soi else None,
                "District": obj.district_soi.district_name if obj.district_soi else None,
                "Tehsil": obj.tehsil_soi.tehsil_name if obj.tehsil_soi else None,
            },
            entity_type="plan",
            entity_id=obj.id,
            entity_name=obj.plan,
            village=obj.village_name,
        )


def _resolve_plan_location_input(raw_code):
    """Resolve OLC, DIGIPIN (incl. dotted), coords, map URL, PIN, Hindi/fuzzy name, or postal address."""
    from public_api.location_code_service import resolve_locality_reference
    from utilities.fuzzy_search import search_anything

    text = str(raw_code or "").strip()
    if not text:
        return None

    res = search_anything(
        text,
        limit=5,
        include_codes=False,
        include_nearby=False,
    )
    pq = res.get("parsed_query") or {}
    if pq.get("query_kind") == "short_map_url":
        warns = pq.get("warnings") or ["Shortened map URLs cannot be expanded offline."]
        raise ValueError(warns[0])
    if pq.get("lat") is not None and pq.get("lon") is not None:
        return (round(float(pq["lat"]), 8), round(float(pq["lon"]), 8))

    for hit in res.get("results") or []:
        if hit.get("entity_type") == "pipeline":
            continue
        cent = hit.get("centroid") or {}
        mm = hit.get("match_meta") or {}
        if cent.get("lat") is not None and cent.get("lon") is not None:
            if mm.get("confidence") in {"exact", "high"} or pq.get("query_kind") == "domain_id":
                return (round(float(cent["lat"]), 8), round(float(cent["lon"]), 8))

    from utilities.location_codes import parse_location_code_input

    parsed = parse_location_code_input(
        text, locality_resolver=resolve_locality_reference
    )
    return (round(parsed.latitude, 8), round(parsed.longitude, 8))


class PlanCreateSerializer(serializers.ModelSerializer):
    """
    Serializer for creating watershed plans
    """

    location_code = serializers.CharField(
        write_only=True, required=False, allow_blank=True
    )

    class Meta:
        model = PlanApp
        fields = [
            "plan",
            "state_soi",
            "district_soi",
            "tehsil_soi",
            "village_name",
            "gram_panchayat",
            "facilitator_name",
            "enabled",
            "is_completed",
            "is_dpr_generated",
            "is_dpr_reviewed",
            "is_dpr_approved",
            "latitude",
            "longitude",
            "location_code",
        ]

    def validate(self, data):
        """
        Additional validation to ensure required fields are present
        """
        raw_code = data.pop("location_code", None)
        if raw_code and (data.get("latitude") is None or data.get("longitude") is None):
            try:
                coords = _resolve_plan_location_input(raw_code)
            except ValueError as exc:
                raise serializers.ValidationError({"location_code": str(exc)})
            if coords is None:
                raise serializers.ValidationError(
                    {"location_code": f"Could not resolve location input: {raw_code!r}"}
                )
            data["latitude"], data["longitude"] = coords
        required_fields = [
            "plan",
            "state_soi",
            "district_soi",
            "village_name",
            "gram_panchayat",
            "facilitator_name",
        ]
        for field in required_fields:
            if field not in data or not data[field]:
                raise serializers.ValidationError(f"{field} is required")

        if not data.get("tehsil_soi"):
            raise serializers.ValidationError("tehsil_soi is required")

        request = self.context.get("request")
        if request and request.parser_context.get("kwargs"):
            project_id = request.parser_context["kwargs"].get("project_pk")
            if project_id and data.get("plan"):
                existing_plan = PlanApp.objects.filter(
                    project_id=project_id, plan=data["plan"]
                ).exists()

                if existing_plan:
                    raise serializers.ValidationError(
                        {
                            "message": "A plan with this name already exists. Please provide a different name"
                        }
                    )

        if not data["state_soi"].active_status:
            raise serializers.ValidationError("The state is not active.")

        if not data["district_soi"].active_status:
            raise serializers.ValidationError("The district is not active.")

        if data.get("tehsil_soi") and not data["tehsil_soi"].active_status:
            raise serializers.ValidationError("The tehsil is not active.")

        return data


class PlanUpdateSerializer(serializers.ModelSerializer):
    """
    Serializer for updating watershed plans
    Allows updating all plan fields except auto-generated ones
    """

    location_code = serializers.CharField(
        write_only=True, required=False, allow_blank=True
    )

    class Meta:
        model = PlanApp
        fields = [
            "plan",
            "state_soi",
            "district_soi",
            "tehsil_soi",
            "village_name",
            "gram_panchayat",
            "facilitator_name",
            "enabled",
            "is_completed",
            "is_dpr_generated",
            "is_dpr_reviewed",
            "is_dpr_approved",
            "latitude",
            "longitude",
            "location_code",
        ]

    def validate(self, data):
        raw_code = data.pop("location_code", None)
        if raw_code and (data.get("latitude") is None or data.get("longitude") is None):
            try:
                coords = _resolve_plan_location_input(raw_code)
            except ValueError as exc:
                raise serializers.ValidationError({"location_code": str(exc)})
            if coords is None:
                raise serializers.ValidationError(
                    {"location_code": f"Could not resolve location input: {raw_code!r}"}
                )
            data["latitude"], data["longitude"] = coords
        if "plan" in data:
            instance = getattr(self, "instance", None)
            if instance:
                project = instance.project
                if project:
                    existing_plan = (
                        PlanApp.objects.filter(project=project, plan=data["plan"])
                        .exclude(id=instance.id)
                        .exists()
                    )

                    if existing_plan:
                        raise serializers.ValidationError(
                            {
                                "plan": "A plan with the same name already exists in this project"
                            }
                        )

        if "state_soi" in data and not data["state_soi"].active_status:
            raise serializers.ValidationError("The state is not active.")
        if "district_soi" in data and not data["district_soi"].active_status:
            raise serializers.ValidationError("The district is not active.")
        if "tehsil_soi" in data and not data["tehsil_soi"].active_status:
            raise serializers.ValidationError("The tehsil is not active.")

        return data

    def update(self, instance, validated_data):
        """
        Update the plan instance and set updated_by
        """
        request = self.context.get("request")
        if request and hasattr(request, "user"):
            instance.updated_by = request.user

        return super().update(instance, validated_data)
