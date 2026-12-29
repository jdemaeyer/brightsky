import os

from brightsky.cli import cli
from brightsky.utils import configure_logging, configure_sentry, load_dotenv


def _getenv_float(key):
    x = os.getenv(key)
    return float(x) if x else None


if __name__ == '__main__':
    load_dotenv()
    configure_logging()
    configure_sentry(
        stack_frame_variables=True,
        traces_sample_rate=_getenv_float('SENTRY_TRACES_SAMPLE_RATE'),
    )
    cli(prog_name='python -m brightsky')
