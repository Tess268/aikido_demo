import unittest

from flask import json

from openapi_server.models.health200_response import Health200Response  # noqa: E501
from openapi_server.models.rfid_scan import RFIDScan  # noqa: E501
from openapi_server.models.reader_config import ReaderConfig  # noqa: E501
from openapi_server.models.scan_response import ScanResponse  # noqa: E501
from openapi_server.models.tag import Tag  # noqa: E501
from openapi_server.test import BaseTestCase


class TestDefaultController(BaseTestCase):
    """DefaultController integration test stubs"""

    def test_get_reader_config(self):
        """Test case for get_reader_config

        Get reader configuration
        """
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/readers/{reader_id}/config'.format(reader_id='reader_id_example'),
            method='GET',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_health(self):
        """Test case for health

        Health check for the service
        """
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/health',
            method='GET',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_list_tags(self):
        """Test case for list_tags

        List active/known tags (supports filtering)
        """
        query_string = [('status', 'status_example'),
                        ('limit', 50),
                        ('offset', 0)]
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/tags',
            method='GET',
            headers=headers,
            query_string=query_string)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_post_scan(self):
        """Test case for post_scan

        Accept a single RFID scan from a reader
        """
        rfid_scan = {"tagId":"tagId","readerId":"readerId","timestamp":"2000-01-23T04:56:07.000+00:00"}
        headers = { 
            'Accept': 'application/json',
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/scan',
            method='POST',
            headers=headers,
            data=json.dumps(rfid_scan),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_update_reader_config(self):
        """Test case for update_reader_config

        Update reader configuration
        """
        reader_config = {"rssiThreshold":0,"zone":"zone","description":"description","readerId":"readerId","enabled":True}
        headers = { 
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/readers/{reader_id}/config'.format(reader_id='reader_id_example'),
            method='PUT',
            headers=headers,
            data=json.dumps(reader_config),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))


if __name__ == '__main__':
    unittest.main()
