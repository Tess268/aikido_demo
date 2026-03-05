import unittest

from flask import json

from openapi_server.models.repair_schedule import RepairSchedule  # noqa: E501
from openapi_server.test import BaseTestCase


class TestDefaultController(BaseTestCase):
    """DefaultController integration test stubs"""

    def test_schedule_post(self):
        """Test case for schedule_post

        Plan repair
        """
        repair_schedule = {"trackId":1,"startTime":"2000-01-23T04:56:07.000+00:00","wagonId":0,"technicianId":6,"estimatedDuration":5}
        headers = { 
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/schedule',
            method='POST',
            headers=headers,
            data=json.dumps(repair_schedule),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_schedule_wagon_id_cancel_post(self):
        """Test case for schedule_wagon_id_cancel_post

        Cancel repair schedule (compensation action)
        """
        headers = { 
        }
        response = self.client.open(
            '/schedule/{wagon_id}/cancel'.format(wagon_id='wagon_id_example'),
            method='POST',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_schedule_wagon_id_get(self):
        """Test case for schedule_wagon_id_get

        Get schedule for a specific wagon
        """
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/schedule/{wagon_id}'.format(wagon_id='wagon_id_example'),
            method='GET',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))


if __name__ == '__main__':
    unittest.main()
