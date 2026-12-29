from brightsky.utils import configure_sentry_web

# Web workers are separate processes that don't run __main__. This must happen
# before the app is created.
configure_sentry_web()

from .app import app, make_app  # noqa: E402


__all__ = [
    'app',
    'make_app',
]
