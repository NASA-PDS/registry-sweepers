"""Unit tests for query builder functions in queries.py"""
from pds.registrysweepers.ancestry.queries import product_class_query_factory
from pds.registrysweepers.ancestry.queries import ProductClass


class TestProductClassQueryFactory:
    """Test product_class_query_factory constructs correct queries"""

    def test_bundle_query_structure(self):
        """Verify bundle query includes correct product_class filter"""
        query = product_class_query_factory(ProductClass.BUNDLE)

        assert "query" in query
        assert "bool" in query["query"]
        assert "filter" in query["query"]["bool"]
        filters = query["query"]["bool"]["filter"]
        assert len(filters) == 1
        assert filters[0] == {"term": {"product_class": "Product_Bundle"}}

    def test_collection_query_structure(self):
        """Verify collection query includes correct product_class filter"""
        query = product_class_query_factory(ProductClass.COLLECTION)

        assert "query" in query
        assert "bool" in query["query"]
        assert "filter" in query["query"]["bool"]
        filters = query["query"]["bool"]["filter"]
        assert len(filters) == 1
        assert filters[0] == {"term": {"product_class": "Product_Collection"}}

    def test_non_aggregate_query_structure(self):
        """Verify non-aggregate query excludes bundles and collections"""
        query = product_class_query_factory(ProductClass.NON_AGGREGATE)

        assert "query" in query
        assert "bool" in query["query"]
        assert "must_not" in query["query"]["bool"]
        must_not = query["query"]["bool"]["must_not"]
        assert len(must_not) == 1
        assert must_not[0] == {"terms": {"product_class": ["Product_Bundle", "Product_Collection"]}}
