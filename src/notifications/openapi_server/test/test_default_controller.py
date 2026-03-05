import unittest

from flask import json

from openapi_server.models.notification_request import NotificationRequest  # noqa: E501
from openapi_server.models.notification_response import NotificationResponse  # noqa: E501
from openapi_server.models.subscription import Subscription  # noqa: E501
from openapi_server.models.subscription_request import SubscriptionRequest  # noqa: E501
from openapi_server.test import BaseTestCase


class TestDefaultController(BaseTestCase):
    """DefaultController integration test stubs"""

    def test_notifications_post(self):
        """Test case for notifications_post

        Send a notification to a user or service
        """
        notification_request = {"metadata":"{}","recipient":"recipient","channel":"email","message":"message"}
        headers = { 
            'Accept': 'application/json',
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/notifications',
            method='POST',
            headers=headers,
            data=json.dumps(notification_request),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_subscriptions_get(self):
        """Test case for subscriptions_get

        List all active subscriptions
        """
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/subscriptions',
            method='GET',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_subscriptions_post(self):
        """Test case for subscriptions_post

        Subscribe a user or service to specific event types
        """
        subscription_request = {"endpoint":"endpoint","subscriber":"subscriber","channel":"email","eventType":"eventType"}
        headers = { 
            'Accept': 'application/json',
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/subscriptions',
            method='POST',
            headers=headers,
            data=json.dumps(subscription_request),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))


if __name__ == '__main__':
    unittest.main()
