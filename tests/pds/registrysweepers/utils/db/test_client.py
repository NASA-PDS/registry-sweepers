import os
import unittest
from unittest.mock import patch

from pds.registrysweepers.utils.db.client import AWS_SIGNING_SERVICES_BY_OPENSEARCH_TYPE
from pds.registrysweepers.utils.db.client import DEFAULT_OPENSEARCH_TYPE
from pds.registrysweepers.utils.db.client import get_aws_aoss_client_from_ssm
from pds.registrysweepers.utils.db.client import get_aws_signing_service


class GetAwsSigningServiceTestCase(unittest.TestCase):
    def test_a_default_is_used_when_opensearch_type_is_unset(self):
        self.assertIn(DEFAULT_OPENSEARCH_TYPE, AWS_SIGNING_SERVICES_BY_OPENSEARCH_TYPE)
        with patch.dict(os.environ, clear=True):
            self.assertIn(get_aws_signing_service(), AWS_SIGNING_SERVICES_BY_OPENSEARCH_TYPE.values())

    def test_serverless_uses_aoss(self):
        with patch.dict(os.environ, {"OPENSEARCH_TYPE": "serverless"}, clear=True):
            self.assertEqual("aoss", get_aws_signing_service())

    def test_managed_uses_es(self):
        with patch.dict(os.environ, {"OPENSEARCH_TYPE": "managed"}, clear=True):
            self.assertEqual("es", get_aws_signing_service())

    def test_unsupported_type_raises(self):
        with patch.dict(os.environ, {"OPENSEARCH_TYPE": "elasticsearch"}, clear=True):
            with self.assertRaises(ValueError):
                get_aws_signing_service()


class GetAwsAossClientFromSsmTestCase(unittest.TestCase):
    @patch("pds.registrysweepers.utils.db.client.get_aws_opensearch_client")
    @patch("pds.registrysweepers.utils.db.client.RequestsAWSV4SignerAuth")
    @patch("pds.registrysweepers.utils.db.client.boto3.Session")
    @patch("pds.registrysweepers.utils.db.client.log_assumed_identity")
    def test_signs_requests_with_the_service_for_the_opensearch_type(self, _log, session, signer_auth, _client):
        for opensearch_type, expected_service in (("serverless", "aoss"), ("managed", "es")):
            with self.subTest(opensearch_type=opensearch_type):
                signer_auth.reset_mock()
                with patch.dict(os.environ, {"OPENSEARCH_TYPE": opensearch_type}, clear=True):
                    get_aws_aoss_client_from_ssm("https://example.us-west-2.amazonaws.com")
                signer_auth.assert_called_once_with(session.return_value.get_credentials.return_value, "us-west-2", expected_service)
