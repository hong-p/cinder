# Copyright 2026 Everpure, Inc.
# All Rights Reserved.
#
#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.
"""Tests for the os-list_changed_blocks volume action (CBT query API)."""

from unittest import mock

from oslo_serialization import jsonutils
import webob

from cinder.api.contrib import volume_actions
from cinder.api import microversions as mv
from cinder import context
from cinder import exception
from cinder.tests.unit.api import fakes
from cinder.tests.unit import fake_constants as fake
from cinder.tests.unit import fake_volume
from cinder.tests.unit import test
from cinder.volume import api as volume_api


class VolumeListChangedBlocksControllerTest(test.TestCase):
    """Tests for the os-list_changed_blocks action controller."""

    def setUp(self):
        super(VolumeListChangedBlocksControllerTest, self).setUp()
        self.context = context.RequestContext(fake.USER_ID, fake.PROJECT_ID,
                                              is_admin=False,
                                              roles=['member', 'reader'])
        self.controller = volume_actions.VolumeActionsController()

    def _req(self, body, vol_id, version=mv.LIST_CHANGED_BLOCKS):
        req = fakes.HTTPRequest.blank(
            '/v3/%s/volumes/%s/action' % (fake.PROJECT_ID, vol_id))
        req.method = "POST"
        req.body = jsonutils.dump_as_bytes(body)
        req.environ['cinder.context'] = self.context
        req.api_version_request = mv.get_api_version(version)
        req.headers["content-type"] = "application/json"
        return req

    def _volume(self):
        return fake_volume.fake_volume_obj(self.context, id=fake.VOLUME_ID,
                                           project_id=fake.PROJECT_ID)

    def test_window_changed_blocks_no_window(self):
        extents = [{'offset': 4096, 'length': 4096, 'exists': True},
                   {'offset': 0, 'length': 4096, 'exists': True}]
        result, marker = self.controller._window_changed_blocks(
            extents, None, None, None, None)
        self.assertEqual(
            [{'offset': 0, 'length': 4096, 'exists': True},
             {'offset': 4096, 'length': 4096, 'exists': True}], result)
        self.assertIsNone(marker)

    def test_window_changed_blocks_byte_window_clips(self):
        extents = [{'offset': 0, 'length': 8192, 'exists': True},
                   {'offset': 1048576, 'length': 4096, 'exists': True}]
        result, marker = self.controller._window_changed_blocks(
            extents, 4096, 4096, None, None)
        # Only the [4096, 8192) slice of the first extent intersects.
        self.assertEqual(
            [{'offset': 4096, 'length': 4096, 'exists': True}], result)
        self.assertIsNone(marker)

    def test_window_changed_blocks_pagination(self):
        extents = [{'offset': 0, 'length': 4096, 'exists': True},
                   {'offset': 4096, 'length': 4096, 'exists': True},
                   {'offset': 8192, 'length': 4096, 'exists': True}]
        result, marker = self.controller._window_changed_blocks(
            extents, None, None, None, 2)
        self.assertEqual(2, len(result))
        self.assertEqual(8192, marker)
        # Continue from the marker.
        result2, marker2 = self.controller._window_changed_blocks(
            extents, None, None, marker, 2)
        self.assertEqual(
            [{'offset': 8192, 'length': 4096, 'exists': True}], result2)
        self.assertIsNone(marker2)

    @mock.patch.object(volume_api.API, 'get_changed_blocks')
    @mock.patch.object(volume_api.API, 'get_snapshot')
    @mock.patch.object(volume_api.API, 'get')
    def test_list_changed_blocks(self, mock_get, mock_get_snap, mock_gcb):
        mock_get.return_value = self._volume()
        mock_get_snap.side_effect = lambda ctx, sid: mock.Mock(id=sid)
        mock_gcb.return_value = [
            {'offset': 0, 'length': 4096, 'exists': True},
            {'offset': 4096, 'length': 4096, 'exists': True}]
        body = {'os-list_changed_blocks': {
            'base_snapshot_id': fake.SNAPSHOT_ID,
            'target_snapshot_id': fake.SNAPSHOT2_ID}}
        req = self._req(body, fake.VOLUME_ID)

        resp = self.controller._list_changed_blocks(
            req, fake.VOLUME_ID, body=body)

        self.assertEqual(mock_gcb.return_value, resp['changed_blocks'])
        self.assertIsNone(resp['changed_blocks_next_marker'])
        # base + target snapshots were both resolved.
        self.assertEqual(2, mock_get_snap.call_count)

    @mock.patch.object(volume_api.API, 'get_changed_blocks')
    @mock.patch.object(volume_api.API, 'get_snapshot')
    @mock.patch.object(volume_api.API, 'get')
    def test_list_changed_blocks_full_diff_without_base(
            self, mock_get, mock_get_snap, mock_gcb):
        mock_get.return_value = self._volume()
        mock_get_snap.side_effect = lambda ctx, sid: mock.Mock(id=sid)
        mock_gcb.return_value = []
        body = {'os-list_changed_blocks': {
            'target_snapshot_id': fake.SNAPSHOT_ID}}
        req = self._req(body, fake.VOLUME_ID)

        self.controller._list_changed_blocks(req, fake.VOLUME_ID, body=body)

        # No base snapshot -> only the target is looked up, base is None.
        mock_get_snap.assert_called_once_with(self.context, fake.SNAPSHOT_ID)
        _, _, base_arg, _ = mock_gcb.call_args[0]
        self.assertIsNone(base_arg)

    @mock.patch.object(volume_api.API, 'get_changed_blocks', return_value=None)
    @mock.patch.object(volume_api.API, 'get_snapshot')
    @mock.patch.object(volume_api.API, 'get')
    def test_list_changed_blocks_unsupported_returns_conflict(
            self, mock_get, mock_get_snap, mock_gcb):
        mock_get.return_value = self._volume()
        mock_get_snap.side_effect = lambda ctx, sid: mock.Mock(id=sid)
        body = {'os-list_changed_blocks': {
            'target_snapshot_id': fake.SNAPSHOT_ID}}
        req = self._req(body, fake.VOLUME_ID)

        self.assertRaises(webob.exc.HTTPConflict,
                          self.controller._list_changed_blocks,
                          req, fake.VOLUME_ID, body=body)

    @mock.patch.object(volume_api.API, 'get')
    def test_list_changed_blocks_pre_microversion(self, mock_get):
        mock_get.return_value = self._volume()
        body = {'os-list_changed_blocks': {
            'target_snapshot_id': fake.SNAPSHOT_ID}}
        req = self._req(body, fake.VOLUME_ID,
                        version=mv.EXTEND_VOLUME_COMPLETION)
        self.assertRaises(exception.VersionNotFoundForAPIMethod,
                          self.controller._list_changed_blocks,
                          req, fake.VOLUME_ID, body=body)


class VolumeGetChangedBlocksAPITest(test.TestCase):
    """Tests for cinder.volume.api.API.get_changed_blocks."""

    def setUp(self):
        super(VolumeGetChangedBlocksAPITest, self).setUp()
        self.ctxt = context.get_admin_context()
        self.api = volume_api.API()

    @staticmethod
    def _snap(volume_id, provider_id='prov', status='available',
              snap_id='snap'):
        return mock.Mock(id=snap_id, volume_id=volume_id, status=status,
                         provider_id=provider_id)

    def test_snapshot_of_wrong_volume_raises(self):
        volume = mock.Mock(id=fake.VOLUME_ID)
        base = self._snap('a-different-volume')
        target = self._snap(fake.VOLUME_ID)
        self.assertRaises(exception.InvalidSnapshot,
                          self.api.get_changed_blocks,
                          self.ctxt, volume, base, target)

    def test_unavailable_snapshot_raises(self):
        volume = mock.Mock(id=fake.VOLUME_ID)
        base = self._snap(fake.VOLUME_ID, status='creating')
        target = self._snap(fake.VOLUME_ID)
        self.assertRaises(exception.InvalidSnapshot,
                          self.api.get_changed_blocks,
                          self.ctxt, volume, base, target)

    def test_unsupported_returns_none(self):
        volume = mock.Mock(id=fake.VOLUME_ID)
        target = self._snap(fake.VOLUME_ID)
        with mock.patch.object(self.api.volume_rpcapi, 'supports_cbt',
                               return_value=False):
            self.assertIsNone(self.api.get_changed_blocks(
                self.ctxt, volume, None, target))

    def test_success_passes_provider_ids(self):
        volume = mock.Mock(id=fake.VOLUME_ID)
        base = self._snap(fake.VOLUME_ID, provider_id='base-prov')
        target = self._snap(fake.VOLUME_ID, provider_id='target-prov')
        extents = [{'offset': 0, 'length': 512, 'exists': True}]
        with mock.patch.object(self.api.volume_rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.api.volume_rpcapi, 'get_cbt_extents',
                                  return_value=extents) as mock_get:
            result = self.api.get_changed_blocks(
                self.ctxt, volume, base, target)
        self.assertEqual(extents, result)
        mock_get.assert_called_once_with(
            self.ctxt, volume, 'base-prov', 'target-prov')

    def test_full_diff_passes_none_base(self):
        volume = mock.Mock(id=fake.VOLUME_ID)
        target = self._snap(fake.VOLUME_ID, provider_id='target-prov')
        with mock.patch.object(self.api.volume_rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.api.volume_rpcapi, 'get_cbt_extents',
                                  return_value=[]) as mock_get:
            self.api.get_changed_blocks(self.ctxt, volume, None, target)
        mock_get.assert_called_once_with(
            self.ctxt, volume, None, 'target-prov')
