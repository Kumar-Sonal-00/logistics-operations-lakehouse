import pytest
from src.common.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark():
    session = get_spark_session("LogisticsLakehouseTests")
    yield session
    session.stop()
