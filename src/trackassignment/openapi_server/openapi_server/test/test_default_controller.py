# coding: utf-8

from __future__ import absolute_import
import unittest

from flask import json
from six import BytesIO

from openapi_server.models.track_assignment import TrackAssignment  # noqa: E501
from openapi_server.models.track_assignment_request import TrackAssignmentRequest  # noqa: E501
from openapi_server.models.track_reassignment_request import TrackReassignmentRequest  # noqa: E501
from openapi_server.models.unassign_track_post_request import UnassignTrackPostRequest  # noqa: E501
from openapi_server.test import BaseTestCase


class TestDefaultController(BaseTestCase):
    """DefaultController integration test stubs"""

    def test_assign_track_post(self):
        """Test case for assign_track_post

        Assign a track to a damaged wagon
        """
        track_assignment_request = {"wagonId":0,"damageType":"structural"}
        headers = { 
            'Accept': 'application/json',
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/assignTrack',
            method='POST',
            headers=headers,
            data=json.dumps(track_assignment_request),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_track_wagon_id_get(self):
        """Test case for track_wagon_id_get

        Get track assignment for a specific wagon
        """
        headers = { 
            'Accept': 'application/json',
        }
        response = self.client.open(
            '/track/{wagon_id}'.format(wagon_id='wagon_id_example'),
            method='GET',
            headers=headers)
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_track_wagon_id_reassign_post(self):
        """Test case for track_wagon_id_reassign_post

        Reassign a wagon to a different track
        """
        track_reassignment_request = {"reason":"reason","newTrackId":0}
        headers = { 
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/track/{wagon_id}/reassign'.format(wagon_id=56),
            method='POST',
            headers=headers,
            data=json.dumps(track_reassignment_request),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))

    def test_unassign_track_post(self):
        """Test case for unassign_track_post

        Unassign a track from a wagon (compensation)
        """
        unassign_track_post_request = openapi_server.UnassignTrackPostRequest()
        headers = { 
            'Content-Type': 'application/json',
        }
        response = self.client.open(
            '/unassignTrack',
            method='POST',
            headers=headers,
            data=json.dumps(unassign_track_post_request),
            content_type='application/json')
        self.assert200(response,
                       'Response body is : ' + response.data.decode('utf-8'))


if __name__ == '__main__':
    unittest.main()
