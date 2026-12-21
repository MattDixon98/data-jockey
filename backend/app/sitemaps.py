"""The sitemap Google reads: an index at /sitemap.xml pointing at one file per section
(/sitemap-pages.xml, /sitemap-races.xml, past 50,000 races also ?p=2...). The React
app's pages, which Django doesn't render but knows from the snapshot. Paths must
match frontend/src/App.tsx."""
from django.contrib.sitemaps import Sitemap

from api import queries


class PageSitemap(Sitemap):
  def items(self):
    return ["/", "/scorecard"]

  def location(self, item):
    return item


class RaceSitemap(Sitemap):
  """Every race in the snapshot (UK/IRE only), newest first: its card, then its result."""
  # 50,000 URLs a file is the sitemap limit; past it Django pages them (?p=2), and
  # the index lists each page.
  limit = 50000

  def items(self):
    return queries.races().order_by("-race_date", "race_time", "race_id").values_list("race_id", flat=True)

  def location(self, race_id):
    return f"/races/{race_id}"


SITEMAPS = {"pages": PageSitemap, "races": RaceSitemap}
