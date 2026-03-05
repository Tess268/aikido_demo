import unittest

from flask import json

from openapi_server.models.inspection_report import InspectionReport  # noqa: E501
from openapi_server.test import BaseTestCase


class TestDefaultController(BaseTestCase):
    """DefaultController integration test stubs"""

    def test_inspection_post(self):
        """Test case for inspection_post

        Register wagon for inspection
        """
        inspection_report = {"damageCategories":["damageCategories","damageCategories"],"inspectorId":"inspectorId","damageFound":True,"wagonId":"wagonId","inspectionDate":"2000-01-23T04:56:07.000+00:00"}
        headers = { 
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/inspection',
            method='POST',
            headers=headers,
            data=json.dumps(inspection_report),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_inspection_wagon_id_get(self):
        """Test case for inspection_wagon_id_get

        Get inspection report for a wagon
        """
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/inspection/{wagon_id}'.format(wagon_id='wagon_id_example'),
            method='GET',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))


if __name__ == '__main__':
    unittest.main()
