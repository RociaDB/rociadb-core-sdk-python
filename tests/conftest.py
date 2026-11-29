"""Shared fixtures: an in-process server, a mock IdP, and clients built against them."""

from __future__ import annotations

import os
from typing import AsyncIterator, Iterator

import pytest

from rociadb_sdk import RociaDbBuilder, RociaDbClient
from support.idp import MockIdp
from support.server import FakeRociaDb

# The mock IdP is on loopback; never send it through an environment proxy.
os.environ["no_proxy"] = os.environ["NO_PROXY"] = "127.0.0.1,localhost"


@pytest.fixture
async def server() -> AsyncIterator[FakeRociaDb]:
    fake = FakeRociaDb()
    await fake.start()
    yield fake
    await fake.stop()


@pytest.fixture
def idp() -> Iterator[MockIdp]:
    mock = MockIdp()
    mock.start()
    yield mock
    mock.stop()


@pytest.fixture
async def client(server: FakeRociaDb) -> AsyncIterator[RociaDbClient]:
    built = await RociaDbBuilder().host(server.address).disable_auth().build()
    yield built
    await built.close()


@pytest.fixture
async def auth_client(server: FakeRociaDb, idp: MockIdp) -> AsyncIterator[RociaDbClient]:
    idp.on_token = server.accepted_tokens.add
    built = await (
        RociaDbBuilder()
        .host(server.address)
        .auth_client_credentials(idp.url, "client", "secret")
        .build()
    )
    yield built
    await built.close()
