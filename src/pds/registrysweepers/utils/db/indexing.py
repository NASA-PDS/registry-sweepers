import logging

import retry
from opensearchpy import OpenSearch
from opensearchpy.exceptions import ConnectionError as OpenSearchConnectionError
from opensearchpy.exceptions import ConnectionTimeout

logger = logging.getLogger(__name__)

MAPPING_POLL_MAX_TRIES = 10
MAPPING_POLL_DELAY_SECONDS = 1


class UnexpectedMappingTypeError(RuntimeError):
    pass


class MissingMappingError(RuntimeError):
    pass


def _get_existing_mapping_type(client: OpenSearch, index_name: str, property_name: str) -> str | None:
    """
    Returns the current mapped type for a given property, or None if the mapping does not yet exist.
    """
    response = client.indices.get_mapping(index=index_name)
    existing_mappings = (
        response.get(index_name, {})
        .get("mappings", {})
    )

    # extract the relevant object, accounting for nesting
    it = existing_mappings
    for node in property_name.split('.'):
        it = it.get('properties', {}).get(node, {})

    return it.get("type")


def _check_mapping(client: OpenSearch, index_name: str, property_name: str, expected_property_type: str) -> None:
    """
    Checks whether the mapping for a given property has propagated with the expected type.
    - Returns silently if the mapping is present and correct.
    - Raises UnexpectedMappingTypeError if the type is wrong.
    - Raises MissingMappingError if the mapping does not yet exist.
    """
    existing_type = _get_existing_mapping_type(client, index_name, property_name)

    if existing_type == expected_property_type:
        return
    elif existing_type is None:
        raise MissingMappingError(f"Mapping for '{property_name}' missing from index.")
    else:
        raise UnexpectedMappingTypeError(
            f"Mapping for '{property_name}' in index '{index_name}' exists with type "
            f"'{existing_type}', but expected '{expected_property_type}'. Cannot remap - manual reindexing to new index "
            f"is necessary."
        )


@retry.retry(
    exceptions=MissingMappingError,
    tries=MAPPING_POLL_MAX_TRIES,
    delay=MAPPING_POLL_DELAY_SECONDS,
    logger=logger,
)
def _await_mapping_creation(client: OpenSearch, index_name: str, property_name: str, property_type: str):
    _check_mapping(client, index_name, property_name, property_type)


@retry.retry(exceptions=(OpenSearchConnectionError, ConnectionTimeout), tries=6, delay=2, backoff=2, logger=logger)
def ensure_index_has_mapping(client: OpenSearch, index_name: str) -> None:
    """
    Ensures the index has mapping metadata, without adding or altering any field mappings.

    An index created without a mappings body, and never written to, has no mapping metadata, and sorting it on a
    metadata field such as _id fails with "No mapping found for [_id] in order to sort on". An empty put_mapping
    creates that metadata, and cannot conflict with existing field mappings.
    """

    # get_mapping can't make this check: it renders an empty mapping as {} whether or not the metadata exists. The _id
    # field mapping is only reported once it does. The response is keyed by concrete index name, which differs from
    # index_name if index_name is an alias.
    response = client.indices.get_field_mapping(fields="_id", index=index_name)
    if response and all("_id" in index_mapping.get("mappings", {}) for index_mapping in response.values()):
        return

    logger.info(f"Index '{index_name}' has no mapping metadata - creating an empty mapping")
    client.indices.put_mapping(index=index_name, body={"properties": {}})


def ensure_index_mapping(client: OpenSearch, index_name: str, property_key: str, property_type: str) -> None:
    """
    Ensures a given property mapping exists with the expected type in the given index,
    polling until the mapping is confirmed active or retries are exhausted.

    Raises:
        UnexpectedMappingTypeError: immediately, if the mapping exists with a conflicting type.
        MissingMappingError: if the mapping fails to propagate within the retry budget.
    """

    try:
        _check_mapping(client, index_name, property_key, property_type)
        return
    except MissingMappingError:
        logger.info(
            f"Mapping for '{property_key}' not yet present in index '{index_name}' - creating mapping with type {property_type}."
        )
        client.indices.put_mapping(
            index=index_name,
            body={"properties": {property_key: {"type": property_type}}},
        )

    _await_mapping_creation(client, index_name, property_key, property_type)
