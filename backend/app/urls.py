from django.contrib.sitemaps.views import index, sitemap
from django.urls import path

from . import views
from .sitemaps import SITEMAPS

urlpatterns = [
  path("", views.home, name="home"),
  path("healthcheck/", views.healthcheck, name="healthcheck"),
  path("robots.txt", views.robots_txt, name="robots_txt"),
  # The index (what robots.txt and Search Console point at), then one file per section.
  path("sitemap.xml", index, {"sitemaps": SITEMAPS, "sitemap_url_name": "sitemap_section"}, name="sitemap"),
  path("sitemap-<section>.xml", sitemap, {"sitemaps": SITEMAPS}, name="sitemap_section"),
]
