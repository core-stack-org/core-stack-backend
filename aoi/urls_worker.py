from django.urls import path

from aoi import views, worker_views

urlpatterns = [
    path("healthz", views.healthz),
    path("api/v1/aoi/steps/<str:dataset>/", worker_views.step),
    path("api/v1/aoi/runs/<str:run_uid>/execute/", worker_views.execute),
    path("api/v1/aoi/datasets/", worker_views.datasets),
]
