"""robots.txt and the sitemap (the app app), here so `manage.py test api` (CI) runs them."""
import datetime

from racing import models

from .snapshot import PAST_RACE, RACE_DAY, TODAY_RACE, SnapshotTestCase

OLD_RACE = 2900


class SearchEngineTests(SnapshotTestCase):
  def test_robots_txt_points_at_the_sitemap_and_leaves_the_api_open(self):
    response = self.client.get("/robots.txt")
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response["Content-Type"], "text/plain")
    body = response.content.decode()
    self.assertIn("Sitemap: http://testserver/sitemap.xml", body)
    self.assertNotIn("Disallow", body)

  def test_sitemap_xml_is_an_index_of_the_sections(self):
    response = self.client.get("/sitemap.xml")
    self.assertEqual(response.status_code, 200)
    body = response.content.decode()
    self.assertIn("<sitemapindex", body)
    # Each section's lastmod is its newest page's: the snapshot's build date.
    for section in ["pages", "races"]:
      self.assertIn(
        f"<sitemap><loc>http://testserver/sitemap-{section}.xml</loc><lastmod>2026-11-19</lastmod></sitemap>",
        body,
      )

  def test_sitemap_sections_list_the_pages_and_every_race(self):
    pages = self.client.get("/sitemap-pages.xml").content.decode()
    races = self.client.get("/sitemap-races.xml").content.decode()
    for path in ["/", "/scorecard"]:
      self.assertIn(f"<loc>http://testserver{path}</loc>", pages)
    for race_id in [TODAY_RACE, PAST_RACE]:
      self.assertIn(f"<loc>http://testserver/races/{race_id}</loc>", races)

  def test_unknown_sitemap_section_is_a_404(self):
    self.assertEqual(self.client.get("/sitemap-nope.xml").status_code, 404)

  def test_race_lastmod_stops_the_day_after_the_race(self):
    # The snapshot was built on RACE_DAY: its races were last changed then, but a race
    # run weeks ago last changed the morning after, when its result came in.
    race_day = RACE_DAY - datetime.timedelta(days=30)
    models.Race.objects.create(race_id=OLD_RACE, meeting_id=11, course_id=2, race_date=race_day, snapshot="past")
    body = self.client.get("/sitemap-races.xml").content.decode()
    self.assertIn(f"<loc>http://testserver/races/{OLD_RACE}</loc><lastmod>2026-10-21</lastmod>", body)
    self.assertIn(f"<loc>http://testserver/races/{TODAY_RACE}</loc><lastmod>2026-11-19</lastmod>", body)
