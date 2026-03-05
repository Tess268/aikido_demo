# coding: utf-8

from __future__ import absolute_import
import unittest

from flask import json
from six import BytesIO

from openapi_server.models.repair_log import RepairLog  # noqa: E501
from openapi_server.test import BaseTestCase


class TestDefaultController(BaseTestCase):
    """DefaultController integration test stubs"""

    def test_repairlog_post(self):
        """Test case for repairlog_post

        Log Repair
        """
        repair_log = {"partsUsed":["partsUsed","partsUsed"],"description":"description","wagonId":"wagonId","repairDate":"2000-01-23T04:56:07.000+00:00","technicianId":"technicianId"}
        headers = { 
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/repairlog',
            method='POST',
            headers=headers,
            data=json.dumps(repair_log),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_repairlog_wagon_id_get(self):
        """Test case for repairlog_wagon_id_get

        Get repair history for a wagon
        """
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/repairlog/{wagon_id}'.format(wagon_id='wagon_id_example'),
            method='GET',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))


if __name__ == '__main__':
    unittest.main()
