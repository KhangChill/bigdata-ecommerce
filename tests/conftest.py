from __future__ import annotations

import sys

import pytest

from tests.support import PROJECT_ROOT


if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


@pytest.fixture(scope="session")
def spark():
    from ecom_pipeline.spark_session import create_spark

    session = create_spark(
        app_name="pytest-ecom",
        master="local[2]",
        driver_memory="2g",
        shuffle_partitions=2,
        enable_ui=False,
    )
    yield session
    session.stop()
