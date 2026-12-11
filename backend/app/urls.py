from django.contrib.sitemaps.views import sitemap
from django.urls import path

from . import views
from .sitemaps import SITEMAPS

urlpatterns = [
  path("", views.home, name="home"),
  path("healthcheck/", views.healthcheck, name="healthcheck"),
  path("robots.txt", views.robots_txt, name="robots_txt"),
  path("sitemap.xml", sitemap, {"sitemaps": SITEMAPS}, name="sitemap"),
]
