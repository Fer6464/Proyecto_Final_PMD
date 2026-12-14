from django.urls import path
from . import views

urlpatterns = [
    path("", views.dashboard, name="dashboard"),
    path("api/datos/", views.api_datos, name="api_datos"),
    path("api/geojson/", views.api_geojson, name="api_geojson"),
]