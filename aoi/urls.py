from django.urls import path

from aoi import views

v2 = "api/v2/"
urlpatterns = [
    path("", views.portal, name="aoi-portal"),
    path("healthz", views.healthz),
    path(f"{v2}auth/google/", views.GoogleSignInView.as_view()),
    path(f"{v2}auth/dev/", views.DevSignInView.as_view()),
    path(f"{v2}auth/logout/", views.SignOutView.as_view()),
    path(f"{v2}auth/me/", views.MeView.as_view()),
    path(f"{v2}keys/", views.KeysView.as_view()),
    path(f"{v2}keys/<str:prefix>/", views.KeyDetailView.as_view()),
    path(f"{v2}datasets/", views.DatasetsView.as_view()),
    path(f"{v2}projects/", views.ProjectsView.as_view()),
    path(f"{v2}projects/<str:uid>/", views.ProjectDetailView.as_view()),
    path(f"{v2}projects/<str:uid>/members/", views.ProjectMembersView.as_view()),
    path(f"{v2}projects/<str:uid>/members/<int:user_id>/", views.ProjectMemberView.as_view()),
    path(f"{v2}aois/", views.AoisView.as_view()),
    path(f"{v2}aois/<str:uid>/", views.AoiDetailView.as_view()),
    path(f"{v2}aois/<str:uid>/status/", views.AoiStatusView.as_view()),
    path(f"{v2}aois/<str:uid>/data/", views.AoiDataView.as_view()),
    path(f"{v2}aois/<str:uid>/timeseries/", views.AoiTimeseriesView.as_view()),
    path(f"{v2}aois/<str:uid>/layers/", views.AoiLayersView.as_view()),
    path(f"{v2}aois/<str:uid>/layers/<int:file_id>/download/", views.AoiDownloadView.as_view()),
    path(f"{v2}aois/<str:uid>/download/", views.AoiArchiveView.as_view()),
    path(f"{v2}aois/<str:uid>/refresh/", views.AoiRefreshView.as_view()),
    path("api/v1/aoi/runs/<str:run_uid>/callback/", views.RunCallbackView.as_view()),
]
