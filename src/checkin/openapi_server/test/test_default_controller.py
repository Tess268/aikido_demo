import unittest

from flask import json

from openapi_server.models.wagon import Wagon  # noqa: E501
from openapi_server.models.wagon_check_in import WagonCheckIn  # noqa: E501
from openapi_server.models.wagon_checkout import WagonCheckout  # noqa: E501
from openapi_server.models.wagon_tag import WagonTag  # noqa: E501
from openapi_server.models.wagon_update import WagonUpdate  # noqa: E501
from openapi_server.test import BaseTestCase


class TestDefaultController(BaseTestCase):
    """DefaultController integration test stubs"""

    def test_cancel_checkin_wagon_id_delete(self):
        """Test case for cancel_checkin_wagon_id_delete

        Cancel check-in for a wagon
        """
        headers = { 
        }
        response = self.client.open(
            '/cancel-checkin/{wagon_id}'.format(wagon_id=56),
            method='DELETE',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_checkin_get(self):
        """Test case for checkin_get

        Get a list of all checked in wagons
        """
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/checkin',
            method='GET',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_checkin_post(self):
        """Test case for checkin_post

        Check-in new wagon in the system
        """
        wagon_check_in = {"owner":"owner","arrivalTime":"2000-01-23T04:56:07.000+00:00","repairType":"repairType","wagonId":0}
        headers = { 
            'Accept': 'application/json',
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/checkin',
            method='POST',
            headers=headers,
            data=json.dumps(wagon_check_in),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_checkin_wagon_id_get(self):
        """Test case for checkin_wagon_id_get

        Get information for the given wagon
        """
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/checkin/{wagon_id}'.format(wagon_id=56),
            method='GET',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_checkin_wagon_id_put(self):
        """Test case for checkin_wagon_id_put

        Update wagon information
        """
        wagon_update = {"trackLocation":"trackLocation","status":"status"}
        headers = { 
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/checkin/{wagon_id}'.format(wagon_id=56),
            method='PUT',
            headers=headers,
            data=json.dumps(wagon_update),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_checkout_wagon_id_post(self):
        """Test case for checkout_wagon_id_post

        Check out a wagon after repair and inspection
        """
        wagon_checkout = {"checkoutTime":"2000-01-23T04:56:07.000+00:00","finalInspectorId":0}
        headers = { 
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/checkout/{wagon_id}'.format(wagon_id=56),
            method='POST',
            headers=headers,
            data=json.dumps(wagon_checkout),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_tag_wagon_id_post(self):
        """Test case for tag_wagon_id_post

        Add RFID tag to a wagon
        """
        wagon_tag = {"tag":"tag"}
        headers = { 
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/tag/{wagon_id}'.format(wagon_id=56),
            method='POST',
            headers=headers,
            data=json.dumps(wagon_tag),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))


if __name__ == '__main__':
    unittest.main()
