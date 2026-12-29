from django.contrib.staticfiles.finders import BaseStorageFinder
from django.contrib.staticfiles.storage import StaticFilesStorage


class StaticRootFinder(BaseStorageFinder):
    # Allows `runserver` to serve files that are in `STATIC_ROOT`
    # like JavaScript, CSS and image files

    storage = StaticFilesStorage

    def list(self, ignore_patterns):
        # `collectstatic` copies the listed files into `STATIC_ROOT`
        return []
