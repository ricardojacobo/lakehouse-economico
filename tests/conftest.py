import pytest

from src.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    sesion = get_spark("tests")
    yield sesion
    sesion.stop()
