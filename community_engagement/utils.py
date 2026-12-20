from .models import Media_type, Community, Location, LocationLevel
from geoadmin.models import State, District, Block
from django.db.models import Q
from django.utils.timezone import now, localtime
from projects.models import Project

def get_media_type(param):
    param = param.lower()
    if "image" in param:
        return Media_type.IMAGE.value
    elif "audio" in param:
        return Media_type.AUDIO.value
    elif "video" in param:
        return Media_type.VIDEO.value
    elif "doc" in param:
        return Media_type.DOC.value
    return ""


def get_community_summary_data(community_id):
    community = Community.objects.get(id=community_id)
    return {
        "community_id": community_id,
        "name": str(community.project.name),
        "description": str(community.project.description),
        "organization": str(community.project.organization),
    }


def _canonicalize_ce_admin(state_name, district_name, block_name):
    """Resolve misspelled/renamed admin names via utilities.fuzzy_search as fallback."""
    try:
        from utilities.fuzzy_search import resolve_admin_hierarchy_fuzzy

        res = resolve_admin_hierarchy_fuzzy(
            state=state_name or None,
            district=district_name or None,
            tehsil=block_name or None,
            source="soi",
        )
        if res.get("resolved"):
            return (
                res.get("state") or state_name or "",
                res.get("district") or district_name or "",
                res.get("tehsil") or block_name or "",
            )
    except Exception:
        pass
    return state_name or "", district_name or "", block_name or ""


def get_communities(state_name, district_name, block_name):
    st_in = str(state_name or "").strip()
    dt_in = str(district_name or "").strip()
    bl_in = str(block_name or "").strip()

    state_obj = State.objects.filter(state_name__iexact=st_in).first() if st_in else None
    district_obj = District.objects.filter(district_name__iexact=dt_in).first() if dt_in else None
    block_obj = Block.objects.filter(block_name__iexact=bl_in).first() if bl_in else None

    if (st_in and not state_obj) or (dt_in and not district_obj) or (bl_in and not block_obj):
        st_c, dt_c, bl_c = _canonicalize_ce_admin(st_in, dt_in, bl_in)
        if not state_obj and st_c:
            state_obj = State.objects.filter(state_name__iexact=st_c).first()
        if not district_obj and dt_c:
            district_obj = District.objects.filter(district_name__iexact=dt_c).first()
        if not block_obj and bl_c:
            block_obj = Block.objects.filter(block_name__iexact=bl_c).first()

    if state_obj and not district_obj and not block_obj:
        communities = Community.objects.filter(locations__state=state_obj).distinct()
    elif district_obj and not state_obj and not block_obj:
        communities = Community.objects.filter(locations__district=district_obj).distinct()
    elif block_obj and not state_obj and not district_obj:
        communities = Community.objects.filter(locations__block=block_obj).distinct()
    elif state_obj and district_obj and not block_obj:
        communities1 = Community.objects.filter(
            locations__state=state_obj, locations__district=district_obj
        ).distinct()
        communities2 = Community.objects.filter(
            locations__state=state_obj,
            locations__district__isnull=True,
            locations__block__isnull=True,
        ).distinct()
        communities = communities1 | communities2
    elif state_obj and block_obj and not district_obj:
        communities1 = Community.objects.filter(
            locations__state=state_obj, locations__block=block_obj
        ).distinct()
        communities2 = Community.objects.filter(
            locations__state=state_obj,
            locations__district__isnull=True,
            locations__block__isnull=True,
        ).distinct()
        communities = communities1 | communities2
    elif district_obj and block_obj and not state_obj:
        communities1 = Community.objects.filter(
            locations__district=district_obj, locations__block=block_obj
        ).distinct()
        communities2 = Community.objects.filter(
            locations__district=district_obj,
            locations__block__isnull=True,
        ).distinct()
        communities = communities1 | communities2
    elif block_obj and district_obj and state_obj:
        communities1 = Community.objects.filter(
            locations__state=state_obj,
            locations__district=district_obj,
            locations__block=block_obj,
        ).distinct()
        communities2 = Community.objects.filter(
            locations__state=state_obj,
            locations__district=district_obj,
            locations__block__isnull=True,
        ).distinct()
        communities3 = Community.objects.filter(
            locations__state=state_obj,
            locations__district__isnull=True,
            locations__block__isnull=True,
        ).distinct()
        communities = communities1 | communities2 | communities3
    else:
        return "no_communities"

    data = [get_community_summary_data(c.id) for c in communities]
    return data


def create_community_for_project(project_data):
    project = Project.objects.create(
        name=project_data.get("name"),
        description=project_data.get("description"),
        organization_id=project_data.get("organization_id"),
        state_id=project_data.get("state_id"),
        district_id=project_data.get("district_id"),
        block_id=project_data.get("block_id"),
        created_by_id=project_data.get("created_by"),
        updated_by_id=project_data.get("updated_by"),
        app_type=project_data.get("app_type", "community_engagement"),
        enabled=True,
    )
    print(f"Project created: {project.name}")

    if project.block_id:
        level = LocationLevel.BLOCK
    elif project.district_id:
        level = LocationLevel.DISTRICT
    elif project.state_id:
        level = LocationLevel.STATE
    else:
        raise ValueError("Project has no location fields set")

    location, created = Location.objects.get_or_create(
        level=level,
        state_id=project.state_id,
        district_id=project.district_id,
        block_id=project.block_id,
    )
    print(f"Location {'created' if created else 'found'}: {location}")

    community = Community.objects.create(project=project)
    community.locations.add(location)
    print(f"Community created: {community.id}")

    return community


def generate_item_title(item_type):
    display_type = item_type.replace("_", " ").title()
    current_time = localtime(now())
    date_str = current_time.strftime("%d %b %Y")
    time_str = current_time.strftime("%I:%M %p").lstrip("0")
    return f"{display_type} - {date_str}, {time_str}"
