import logging
import os

import pytest

from tests.support import opensearch_server
from tests.support.indices import registry_db  # noqa: F401 — imported so pytest discovers the fixture

log = logging.getLogger(__name__)


def pytest_configure(config):
    config.addinivalue_line("markers", "db: tests that require a live OpenSearch instance")

    if hasattr(config, "workerinput"):
        # xdist worker: pick up the URL the controller published
        url = config.workerinput.get("TEST_OPENSEARCH_URL")
        if url:
            os.environ["TEST_OPENSEARCH_URL"] = url
        return

    # Skip container startup when db tests are explicitly excluded
    mark_expr = getattr(config.option, "markexpr", "")
    if mark_expr == "not db":
        return

    if opensearch_server.resolve_url():
        return  # sidecar or manually configured instance available

    if not opensearch_server.docker_available():
        return

    try:
        url = opensearch_server.start_container()
        opensearch_server.wait_for_ready(url)
    except Exception as exc:
        log.error("OpenSearch container failed to start", exc_info=True)
        opensearch_server.stop_container()
        pytest.exit(_container_start_failure_message(exc), returncode=pytest.ExitCode.INTERNAL_ERROR)
    os.environ["TEST_OPENSEARCH_URL"] = url


def _container_start_failure_message(exc: Exception) -> str:
    return (
        "Docker is reachable, but the OpenSearch test container failed to start.\n"
        f"  {type(exc).__name__}: {exc}\n"
        "If the error mentions a mount path such as '~/.rd/docker.sock' or '~/.docker/run/docker.sock'\n"
        "(common with Rancher Desktop, Colima and Docker Desktop on macOS), set:\n"
        "  TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock\n"
        "See README.md > Testing > Running DB tests with a local Docker runtime.\n"
        "Alternatively, set TEST_OPENSEARCH_URL to an existing OpenSearch instance with security disabled."
    )


@pytest.hookimpl(optionalhook=True)
def pytest_configure_node(node):
    """Pass the OpenSearch URL to xdist workers via their workerinput dict."""
    url = os.environ.get("TEST_OPENSEARCH_URL")
    if url:
        node.workerinput["TEST_OPENSEARCH_URL"] = url


def pytest_unconfigure(config):
    if not hasattr(config, "workerinput"):
        opensearch_server.stop_container()


def pytest_collection_modifyitems(config, items):
    for item in items:
        if "registry_db" in getattr(item, "fixturenames", []):
            item.add_marker(pytest.mark.db)


@pytest.fixture(scope="session")
def opensearch_url():
    url = os.environ.get("TEST_OPENSEARCH_URL")
    if url:
        return url
    if os.environ.get("CI"):
        pytest.fail("no OpenSearch available: set TEST_OPENSEARCH_URL or start Docker")
    pytest.skip("no OpenSearch available: set TEST_OPENSEARCH_URL or start Docker")


@pytest.fixture(scope="session")
def opensearch_client(opensearch_url):
    from opensearchpy import OpenSearch
    return OpenSearch(hosts=[opensearch_url])
