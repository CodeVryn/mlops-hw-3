from uuid import uuid4

import pytest

from nimbus.common import connect, drop_space, init_space


@pytest.fixture
def space():
    name = "test_" + uuid4().hex
    try:
        init_space(name)
        yield name
    finally:
        drop_space(name)


@pytest.fixture
def conn(space):
    with connect(space) as db:
        yield db
