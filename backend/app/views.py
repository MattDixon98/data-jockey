from django.http import HttpResponse
from django.shortcuts import render
from django.views.decorators.http import require_GET


def home(request):
  return render(request, "app/home.html", {"title": "Data Jockey"})


def healthcheck(request):
  return HttpResponse("OK")


@require_GET
def robots_txt(request):
  # Served by Django, not as a file, so the sitemap's URL follows the domain the site
  # runs on (SITE_DOMAIN). /api/ stays open: the pages are rendered in the browser
  # from it, so blocking it would leave Google seeing empty pages.
  lines = [
    "User-agent: *",
    "Allow: /",
    "",
    f"Sitemap: {request.build_absolute_uri('/sitemap.xml')}",
  ]
  return HttpResponse("\n".join(lines) + "\n", content_type="text/plain")
