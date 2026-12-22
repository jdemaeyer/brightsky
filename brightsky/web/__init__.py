from brightsky.utils import configure_sentry

# Web workers are separate processes that don't run __main__. This must happen
# before the app is created.
configure_sentry()

from .app import app, make_app  # noqa: E402


__all__ = [
    'app',
    'make_app',
]
