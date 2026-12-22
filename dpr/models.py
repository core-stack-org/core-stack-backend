from django.db import models
from django.db.models import Max, Q
from django.db.models.functions import Greatest
from django.utils import timezone
from plans.models import PlanApp
from users.models import User

DPR_GENERATION_STATUS_CHOICES = [
    ("GENERATING", "GENERATING"),
    ("GENERATED", "GENERATED"),
    ("FAILED", "FAILED"),
]

DPR_REVIEW_STATUS_CHOICES = [
    ("SUBMITTED", "SUBMITTED"),
    ("APPROVED", "APPROVED"),
    ("REVERTED", "REVERTED"),
    ("REJECTED", "REJECTED"),
]

DPR_REVIEW_STATUS_VALUES = {choice[0] for choice in DPR_REVIEW_STATUS_CHOICES}

DPR_STATUS_CHOICES = [
    ("GENERATED", "GENERATED"),
    ("COMPLETED", "COMPLETED"),
    ("SUBMITTED", "SUBMITTED"),
    ("APPROVED", "APPROVED"),
    ("REVERTED", "REVERTED"),
    ("REJECTED", "REJECTED"),
]

DEMAND_STATUS_CHOICES = [
    ("PENDING", "PENDING"),
    ("SUBMITTED", "SUBMITTED"),
    ("APPROVED", "APPROVED"),
    ("REVERTED", "REVERTED"),
    ("REJECTED", "REJECTED"),
]


class ODK_settlement(models.Model):
    settlement_id = models.CharField(max_length=255, primary_key=True)
    settlement_name = models.TextField()
    submission_time = models.DateTimeField()
    submitted_by = models.TextField()
    status_re = models.TextField()
    latitude = models.FloatField(null=True, blank=True)
    longitude = models.FloatField(null=True, blank=True)
    block_name = models.TextField()
    number_of_households = models.IntegerField()
    largest_caste = models.TextField()
    smallest_caste = models.TextField()
    settlement_status = models.TextField()
    plan_id = models.TextField()
    plan_name = models.TextField()
    uuid = models.TextField(unique=True)
    system = models.JSONField(default=dict)
    gps_point = models.JSONField(default=dict)
    farmer_family = models.JSONField()
    livestock_census = models.JSONField()
    nrega_job_aware = models.IntegerField()
    nrega_job_applied = models.IntegerField()
    nrega_job_card = models.IntegerField(default=0)
    nrega_without_job_card = models.IntegerField(default=0)
    nrega_work_days = models.IntegerField(default=0)
    nrega_past_work = models.TextField()
    nrega_raise_demand = models.TextField()
    nrega_demand = models.TextField()
    nrega_issues = models.TextField()
    nrega_community = models.TextField()
    data_settlement = models.JSONField(default=dict, null=True, blank=True)
    modified_data_settlement = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    settlement_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_settlements",
    )

    class Meta:
        verbose_name = "Settlement"
        verbose_name_plural = "Settlements"
        db_table = "odk_settlement"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_odk_settle_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.settlement_name or self.settlement_id or "Unknown"


class ODK_well(models.Model):
    well_id = models.CharField(max_length=255, primary_key=True)
    uuid = models.TextField(unique=True)
    submission_time = models.DateTimeField()
    beneficiary_settlement = models.TextField()
    block_name = models.TextField()
    owner = models.TextField()
    households_benefitted = models.IntegerField()
    caste_uses = models.TextField()
    is_functional = models.TextField()
    need_maintenance = models.TextField()
    plan_id = models.TextField()
    plan_name = models.TextField()
    status_re = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    system = models.JSONField(default=dict)
    gps_point = models.JSONField(default=dict)
    data_well = models.JSONField(default=dict, null=True, blank=True)
    modified_data_well = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    well_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_wells",
    )

    class Meta:
        verbose_name = "Well"
        verbose_name_plural = "Wells"
        db_table = "odk_well"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_odk_well_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.well_id


class ODK_waterbody(models.Model):
    waterbody_id = models.CharField(max_length=255, primary_key=True)
    uuid = models.TextField(unique=True)
    submission_time = models.DateTimeField()
    block_name = models.TextField()
    beneficiary_settlement = models.TextField()
    beneficiary_contact = models.TextField()
    who_manages = models.TextField()
    specify_other_manager = models.TextField()
    owner = models.TextField()
    caste_who_uses = models.TextField()
    household_benefitted = models.IntegerField()
    water_structure_type = models.TextField()
    water_structure_other = models.TextField()
    water_structure_dimension = models.JSONField(default=dict)
    identified_by = models.TextField()
    need_maintenance = models.TextField()
    plan_id = models.TextField()
    plan_name = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    status_re = models.TextField()
    system = models.JSONField(default=dict)
    gps_point = models.JSONField(default=dict)
    data_waterbody = models.JSONField(default=dict, null=True, blank=True)
    modified_data_waterbody = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    waterbody_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_waterbodies",
    )

    class Meta:
        verbose_name = "Waterbody Structure"
        verbose_name_plural = "Waterbody Structures"
        db_table = "odk_waterbody"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_odk_wb_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.waterbody_id


class ODK_groundwater(models.Model):
    recharge_structure_id = models.CharField(max_length=255, primary_key=True)
    uuid = models.TextField(unique=True)
    submission_time = models.DateTimeField()
    beneficiary_settlement = models.TextField()
    block_name = models.TextField()
    work_type = models.TextField()
    plan_id = models.TextField()
    plan_name = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    status_re = models.TextField()
    system = models.JSONField()
    gps_point = models.JSONField()
    work_dimensions = models.JSONField(default=dict)
    data_groundwater = models.JSONField(default=dict, null=True, blank=True)
    modified_data_groundwater = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    recharge_structure_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_groundwater",
    )

    class Meta:
        verbose_name = "Groundwater Structure"
        verbose_name_plural = "Groundwater Structures"
        db_table = "odk_groundwater"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_odk_gw_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.recharge_structure_id

    def update_work_dimensions(self, work_type, work_details):
        work_dimensions = self.work_dimensions.copy()
        work_dimensions[work_type] = work_details
        self.work_dimensions = work_dimensions
        self.save()


class ODK_agri(models.Model):
    irrigation_work_id = models.CharField(max_length=255, primary_key=True)
    uuid = models.TextField(unique=True)
    submission_time = models.DateTimeField()
    beneficiary_settlement = models.TextField()
    block_name = models.TextField()
    work_type = models.TextField()
    plan_id = models.TextField()
    plan_name = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    status_re = models.TextField()
    system = models.JSONField()
    gps_point = models.JSONField()
    work_dimensions = models.JSONField(default=dict)
    data_agri = models.JSONField(default=dict, null=True, blank=True)
    modified_data_agri = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    irrigation_work_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_agri",
    )

    class Meta:
        verbose_name = "Irrigation Structure"
        verbose_name_plural = "Irrigation Structures"
        db_table = "odk_irrigation"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_odk_agri_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.irrigation_work_id

    def update_work_dimensions(self, work_type, work_details):
        work_dimensions = self.work_dimensions.copy()
        work_dimensions[work_type] = work_details
        self.work_dimensions = work_dimensions
        self.save()


class ODK_crop(models.Model):
    crop_grid_id = models.CharField(max_length=255, primary_key=True)
    uuid = models.TextField(max_length=255, unique=True)
    beneficiary_settlement = models.TextField()
    irrigation_source = models.TextField()
    submission_time = models.DateTimeField()
    land_classification = models.TextField()
    cropping_patterns_kharif = models.TextField()
    cropping_patterns_rabi = models.TextField()
    cropping_patterns_zaid = models.TextField()
    agri_productivity = models.TextField()
    plan_id = models.TextField()
    plan_name = models.TextField()
    status_re = models.TextField()
    latitude = models.FloatField(null=True, blank=True)
    longitude = models.FloatField(null=True, blank=True)
    system = models.JSONField()
    gps_point = models.JSONField(default=dict, null=True, blank=True)
    data_crop = models.JSONField(default=dict, null=True, blank=True)
    modified_data_crop = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    crop_pattern_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_crops",
    )

    class Meta:
        verbose_name = "Cropping Pattern"
        verbose_name_plural = "Cropping Patterns"
        db_table = "odk_crop"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_odk_crop_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.crop_grid_id


class ODK_livelihood(models.Model):
    livelihood_id = models.AutoField(primary_key=True)
    uuid = models.CharField(max_length=255, unique=True)
    beneficiary_settlement = models.TextField()
    block_name = models.TextField()
    beneficiary_contact = models.TextField()
    livestock_development = models.TextField()
    submission_time = models.DateTimeField()
    fisheries = models.TextField()
    common_asset = models.TextField()
    plan_id = models.TextField()
    plan_name = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    status_re = models.TextField()
    system = models.JSONField()
    gps_point = models.JSONField()
    data_livelihood = models.JSONField(default=dict, null=True, blank=True)
    modified_data_livelihood = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    livestock_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    plantation_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    fisheries_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    kitchen_garden_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_livelihoods",
    )

    class Meta:
        verbose_name = "Livelihood"
        verbose_name_plural = "Livelihoods"
        db_table = "odk_livelihood"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_odk_live_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return str(self.livelihood_id)


class GW_maintenance(models.Model):
    gw_maintenance_id = models.AutoField(primary_key=True)
    uuid = models.CharField(max_length=255, unique=True)
    plan_id = models.TextField()
    plan_name = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    status_re = models.TextField()
    work_id = models.CharField(max_length=255)
    corresponding_work_id = models.CharField(max_length=255)
    submission_time = models.DateTimeField(null=True, blank=True)
    data_gw_maintenance = models.JSONField(default=dict, null=True, blank=True)
    modified_data_gw_maintenance = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    recharge_structure_maintenance_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_gw_maintenance",
    )

    class Meta:
        verbose_name = "Groundwater Maintenance"
        verbose_name_plural = "Groundwater Maintenance"
        db_table = "odk_gw_maintenance"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_gw_maint_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.uuid or str(self.gw_maintenance_id)


class SWB_RS_maintenance(models.Model):
    swb_rs_maintenance_id = models.AutoField(primary_key=True)
    uuid = models.CharField(max_length=255, unique=True)
    plan_id = models.TextField()
    plan_name = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    status_re = models.TextField()
    work_id = models.CharField(max_length=255)
    corresponding_work_id = models.CharField(max_length=255)
    submission_time = models.DateTimeField(null=True, blank=True)
    data_swb_rs_maintenance = models.JSONField(default=dict, null=True, blank=True)
    modified_data_swb_rs_maintenance = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    swb_rs_maintenance_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_swb_rs_maintenance",
    )

    class Meta:
        verbose_name = "SWB-RS Maintenance"
        verbose_name_plural = "SWB-RS Maintenance"
        db_table = "odk_swb_rs_maintenance"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_swb_rs_mnt_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.uuid or str(self.swb_rs_maintenance_id)


class SWB_maintenance(models.Model):
    swb_maintenance_id = models.AutoField(primary_key=True)
    uuid = models.CharField(max_length=255, unique=True)
    plan_id = models.TextField()
    plan_name = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    status_re = models.TextField()
    work_id = models.CharField(max_length=255)
    corresponding_work_id = models.CharField(max_length=255)
    submission_time = models.DateTimeField(null=True, blank=True)
    data_swb_maintenance = models.JSONField(default=dict, null=True, blank=True)
    modified_data_swb_maintenance = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    swb_maintenance_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_swb_maintenance",
    )

    class Meta:
        verbose_name = "SWB Maintenance"
        verbose_name_plural = "SWB Maintenance"
        db_table = "odk_swb_maintenance"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_swb_maint_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.uuid or str(self.swb_maintenance_id)


class Agri_maintenance(models.Model):
    agri_maintenance_id = models.AutoField(primary_key=True)
    uuid = models.CharField(max_length=255, unique=True)
    plan_id = models.TextField()
    plan_name = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    status_re = models.TextField()
    work_id = models.CharField(max_length=255)
    corresponding_work_id = models.CharField(max_length=255)
    submission_time = models.DateTimeField(null=True, blank=True)
    data_agri_maintenance = models.JSONField(default=dict, null=True, blank=True)
    modified_data_agri_maintenance = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    irrigation_structure_maintenance_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_agri_maintenance",
    )

    class Meta:
        verbose_name = "Agri Maintenance"
        verbose_name_plural = "Agri Maintenance"
        db_table = "odk_agri_maintenance"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_agri_mnt_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return self.uuid or str(self.agri_maintenance_id)


class ODK_agrohorticulture(models.Model):
    agrohorticulture_id = models.AutoField(primary_key=True)
    uuid = models.CharField(max_length=255, unique=True)
    plan_id = models.TextField()
    plan_name = models.TextField()
    latitude = models.FloatField()
    longitude = models.FloatField()
    status_re = models.TextField()
    submission_time = models.DateTimeField(null=True, blank=True)
    data_agohorticulture = models.JSONField(default=dict, null=True, blank=True)
    modified_data_agohorticulture = models.JSONField(default=dict, null=True, blank=True)
    is_moderated = models.BooleanField(default=False, blank=True, null=True)
    moderated_at = models.DateTimeField(null=True, blank=True)
    moderated_by = models.ForeignKey(
        User, on_delete=models.SET_NULL, null=True, blank=True
    )
    moderation_reason = models.TextField(null=True, blank=True)
    moderation_bookmark = models.BooleanField(default=False, blank=True, null=True)
    agrohorticulture_demand_status = models.CharField(
        max_length=255, choices=DEMAND_STATUS_CHOICES, default="PENDING"
    )
    data_before_moderation = models.JSONField(default=dict, null=True, blank=True)
    is_deleted = models.BooleanField(default=False)
    deleted_at = models.DateTimeField(null=True, blank=True)
    deleted_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="deleted_agrohorticulture",
    )

    class Meta:
        verbose_name = "Agrohorticulture"
        verbose_name_plural = "Agrohorticulture"
        db_table = "odk_agrohorticulture"
        indexes = [
            models.Index(
                fields=["plan_id", "-submission_time"],
                condition=Q(is_deleted=False),
                name="idx_agrohort_plan_act",
            ),
        ]

    def __str__(self) -> str:
        return str(self.agrohorticulture_id)


class Overpass_Block_Details(models.Model):
    block_details_id = models.AutoField(primary_key=True)
    location = models.TextField(max_length=511, null=False)
    overpass_response = models.JSONField(null=True, blank=True)

    class Meta:
        verbose_name = "Overpass Block Details"
        verbose_name_plural = "Overpass Block Details"
        db_table = "overpass_block_details"


class DPR_Report(models.Model):
    dpr_report_id = models.AutoField(primary_key=True)
    plan_id = models.OneToOneField(PlanApp, on_delete=models.CASCADE)
    plan_name = models.TextField()
    dpr_report_s3_url = models.TextField(null=True, blank=True)
    dpr_generated_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    created_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="dpr_report_created_by",
    )
    generation_status = models.CharField(
        max_length=32,
        choices=DPR_GENERATION_STATUS_CHOICES,
        default="GENERATED",
        db_index=True,
    )
    review_status = models.CharField(
        max_length=32,
        choices=DPR_REVIEW_STATUS_CHOICES,
        null=True,
        blank=True,
        default=None,
        db_index=True,
    )
    status = models.CharField(
        max_length=255, choices=DPR_STATUS_CHOICES, default="COMPLETED"
    )
    last_updated_at = models.DateTimeField(null=True, blank=True)
    last_updated_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="dpr_report_last_updated_by",
    )

    class Meta:
        verbose_name = "DPR Report"
        verbose_name_plural = "DPR Reports"
        db_table = "dpr_report"

    def __str__(self) -> str:
        return f"{self.plan_name} - {self.dpr_report_id}"

    def _compute_legacy_status(self):
        if self.review_status:
            return self.review_status
        if self.generation_status == "GENERATED":
            return "COMPLETED"
        return self.generation_status or "GENERATED"

    def save(self, *args, **kwargs):
        # Backwards-compat for callers creating DPR_Report(status="APPROVED" / "GENERATING")
        if self._state.adding:
            if self.review_status is None and self.status in DPR_REVIEW_STATUS_VALUES:
                self.review_status = self.status
            elif (
                self.generation_status == "GENERATED"
                and self.status in {"GENERATING", "FAILED"}
            ):
                self.generation_status = self.status

        self.status = self._compute_legacy_status()

        update_fields = kwargs.get("update_fields")
        if update_fields is not None:
            uf = set(update_fields)
            if "generation_status" in uf or "review_status" in uf:
                uf.add("status")
                kwargs["update_fields"] = list(uf)

        super().save(*args, **kwargs)

    @staticmethod
    def get_latest_change_time(plan_id):
        pid = str(plan_id)
        all_models = [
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
        ]
        times = []
        for m in all_models:
            agg = m.objects.filter(plan_id=pid).aggregate(
                latest_submission=Max("submission_time"),
                latest_deletion=Max("deleted_at"),
                latest_moderation=Max("moderated_at"),
            )
            for key in ("latest_submission", "latest_deletion", "latest_moderation"):
                dt = normalize_datetime(agg[key])
                if dt:
                    times.append(dt)
        return max(times) if times else None

    def needs_regeneration(self):
        if not self.dpr_generated_at or not self.dpr_report_s3_url:
            return True
        latest_change = self.get_latest_change_time(self.plan_id_id)
        if not latest_change:
            return False
        return latest_change > self.dpr_generated_at


class DPRStatusHistory(models.Model):
    """Audit trail of DPR_Report review_status transitions."""

    SOURCE_CHOICES = [
        ("api", "API"),
        ("admin", "Admin"),
        ("plan_sync", "Plan Sync"),
        ("task", "Task"),
    ]

    report = models.ForeignKey(
        DPR_Report,
        on_delete=models.CASCADE,
        related_name="status_history",
    )
    old_status = models.CharField(max_length=32, null=True, blank=True)
    new_status = models.CharField(max_length=32, null=True, blank=True)
    changed_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="dpr_status_changes",
    )
    changed_at = models.DateTimeField(auto_now_add=True, db_index=True)
    source = models.CharField(max_length=32, choices=SOURCE_CHOICES, default="api")

    class Meta:
        verbose_name = "DPR Status History"
        verbose_name_plural = "DPR Status History"
        db_table = "dpr_status_history"
        ordering = ["-changed_at", "-id"]

    def __str__(self) -> str:
        return f"DPR#{self.report_id}: {self.old_status or 'NONE'} -> {self.new_status or 'NONE'}"


def normalize_datetime(dt):
    if not dt:
        return None

    if timezone.is_naive(dt):
        return timezone.make_aware(dt, timezone.get_current_timezone())

    return dt


class PlanDemandSummary(models.Model):
    """
    Pre-aggregated per-plan demand counts for fast multi-level rollups
    (All India / State / District / Tehsil / Plan) across years, sectors,
    demand nature (new vs maintenance), ownership (community vs individual),
    beneficiary gender, and workflow approval status.
    """

    SECTOR_CHOICES = [
        ("groundwater_recharge", "Groundwater Recharge"),
        ("irrigation", "Irrigation"),
        ("surface_water_maint", "Surface Water Maint."),
        ("agrohorticulture", "Agrohorticulture"),
        ("livelihood", "Livelihood"),
    ]

    NATURE_CHOICES = [
        ("new", "New"),
        ("maintenance", "Maintenance"),
    ]

    OWNERSHIP_CHOICES = [
        ("community", "Community"),
        ("individual", "Individual"),
        ("unclassified", "Unclassified"),
    ]

    GENDER_CHOICES = [
        ("female", "Female"),
        ("male", "Male"),
        ("other", "Other"),
        ("unknown", "Unknown"),
    ]

    plan = models.ForeignKey(
        PlanApp,
        on_delete=models.CASCADE,
        db_column="plan_id",
        related_name="demand_summaries",
    )
    year = models.SmallIntegerField()
    sector = models.CharField(max_length=32, choices=SECTOR_CHOICES)
    demand_nature = models.CharField(max_length=16, choices=NATURE_CHOICES)
    ownership = models.CharField(max_length=16, choices=OWNERSHIP_CHOICES)
    gender = models.CharField(max_length=16, choices=GENDER_CHOICES)
    status = models.CharField(max_length=16, choices=DEMAND_STATUS_CHOICES)
    demand_count = models.IntegerField(default=0)

    class Meta:
        verbose_name = "Plan Demand Summary"
        verbose_name_plural = "Plan Demand Summaries"
        db_table = "dpr_plan_demand_summary"
        constraints = [
            models.UniqueConstraint(
                fields=[
                    "plan",
                    "year",
                    "sector",
                    "demand_nature",
                    "ownership",
                    "gender",
                    "status",
                ],
                name="uniq_plan_demand_summary_key",
            ),
        ]
        indexes = [
            models.Index(fields=["year", "plan"], name="idx_dem_sum_yr_plan"),
            models.Index(fields=["plan", "year"], name="idx_dem_sum_plan_yr"),
        ]

    def __str__(self) -> str:
        return (
            f"Plan {self.plan_id} ({self.year}) {self.sector}/"
            f"{self.demand_nature}/{self.ownership}/{self.status}: {self.demand_count}"
        )
