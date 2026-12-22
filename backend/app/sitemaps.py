"""The sitemap Google reads: an index at /sitemap.xml pointing at one file per section
(/sitemap-pages.xml, /sitemap-races.xml, past 50,000 races also ?p=2...). The React
app's pages, which Django doesn't render but knows from the snapshot. Paths must
match frontend/src/App.tsx.

lastmod is the date a page last changed, so Google can crawl new and changed pages
first: the snapshot's build date, but a race stops changing once its result is in
(the crawl the morning after it is run)."""
import datetime

from django.contrib.sitemaps import Sitemap

from api import queries
from racing import models

RESULT_LAG = datetime.timedelta(days=1)


def snapshot_built_on():
  info = models.SnapshotInfo.objects.first()
  if info is None:
    return None
  return info.built_at.date()


class PageSitemap(Sitemap):
  """The home page and the scorecard change with every snapshot."""

  def items(self):
    self.built_on = snapshot_built_on()
    return ["/", "/scorecard"]

  def location(self, item):
    return item

  def lastmod(self, item):
    return self.built_on


class RaceSitemap(Sitemap):
  """Every race in the snapshot (UK, Irish, US and French), newest first: its card, then its result."""
  # 50,000 URLs a file is the sitemap limit; past it Django pages them (?p=2), and
  # the index lists each page.
  limit = 50000

  def items(self):
    self.built_on = snapshot_built_on()
    return (
      queries.races()
      .order_by("-race_date", "race_time", "race_id")
      .values_list("race_id", "race_date")
    )

  def location(self, item):
    race_id, _ = item
    return f"/races/{race_id}"

  def lastmod(self, item):
    _, race_date = item
    if race_date is None or self.built_on is None:
      return None
    return min(race_date + RESULT_LAG, self.built_on)


SITEMAPS = {"pages": PageSitemap, "races": RaceSitemap}
