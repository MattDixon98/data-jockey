"""robots.txt and the sitemap (the app app), here so `manage.py test api` (CI) runs them."""
from .snapshot import PAST_RACE, TODAY_RACE, SnapshotTestCase


class SearchEngineTests(SnapshotTestCase):
  def test_robots_txt_points_at_the_sitemap_and_leaves_the_api_open(self):
    response = self.client.get("/robots.txt")
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response["Content-Type"], "text/plain")
    body = response.content.decode()
    self.assertIn("Sitemap: http://testserver/sitemap.xml", body)
    self.assertNotIn("Disallow", body)

  def test_sitemap_lists_the_pages_and_every_race(self):
    response = self.client.get("/sitemap.xml")
    self.assertEqual(response.status_code, 200)
    body = response.content.decode()
    for path in ["/", "/scorecard", f"/races/{TODAY_RACE}", f"/races/{PAST_RACE}"]:
      self.assertIn(f"<loc>http://testserver{path}</loc>", body)
