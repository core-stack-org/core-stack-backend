from django.apps import AppConfig


class AoiConfig(AppConfig):
    default_auto_field = "django.db.models.BigAutoField"
    name = "aoi"
    verbose_name = "Custom AOI service"

    def ready(self):
        # The backend adds each new user to the dashboard's admin group and
        # emails support through Celery (users/signals.py). AOI accounts are not
        # dashboard accounts, and the AOI service runs no Celery, so that
        # handler is off here; the backend itself keeps it.
        from django.contrib.auth import get_user_model
        from django.db.models.signals import post_save

        from users import signals as user_signals

        post_save.disconnect(user_signals.send_email_to_org_admin, sender=get_user_model())
