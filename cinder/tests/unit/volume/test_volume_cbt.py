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
"""Tests for the volume manager Changed Block Tracking (CBT) RPC handlers."""

from unittest import mock

from cinder.tests.unit import fake_constants as fake
from cinder.tests.unit import volume as base
from cinder.volume import driver


class _CBTCapableDriver(object):
    """A stand-in driver class that overrides get_cbt_extents()."""

    def get_cbt_extents(self, volume, from_snapshot, to_snapshot):
        return []


class VolumeManagerCBTTestCase(base.BaseVolumeTestCase):

    def setUp(self):
        super(VolumeManagerCBTTestCase, self).setUp()
        self.volume_obj = {'id': fake.VOLUME_ID}

    def test_supports_cbt_false_for_base_driver(self):
        # The stock test driver does not override BaseVD.get_cbt_extents.
        self.assertFalse(self.volume.supports_cbt(self.context,
                                                  self.volume_obj))

    def test_supports_cbt_true_when_overridden(self):
        self.volume.driver = _CBTCapableDriver()
        self.assertTrue(self.volume.supports_cbt(self.context,
                                                 self.volume_obj))

    def test_supports_cbt_handles_missing_attribute(self):
        # Defensive: a driver object without the method at all.
        driver_obj = mock.Mock(spec=[])
        self.volume.driver = driver_obj
        self.assertFalse(self.volume.supports_cbt(self.context,
                                                  self.volume_obj))

    def test_get_cbt_extents_delegates_to_driver(self):
        extents = [{'offset': 0, 'length': 4096, 'exists': True}]
        with mock.patch.object(self.volume.driver, 'get_cbt_extents',
                               return_value=extents) as mock_get:
            result = self.volume.get_cbt_extents(
                self.context, self.volume_obj, 'snap-old', 'snap-new')
        self.assertEqual(extents, result)
        mock_get.assert_called_once_with(self.volume_obj, 'snap-old',
                                         'snap-new')

    def test_get_cbt_extents_returns_none_on_driver_error(self):
        with mock.patch.object(self.volume.driver, 'get_cbt_extents',
                               side_effect=Exception('boom')):
            result = self.volume.get_cbt_extents(
                self.context, self.volume_obj, 'snap-old', 'snap-new')
        self.assertIsNone(result)

    def test_create_cbt_snapshot_delegates_to_driver(self):
        with mock.patch.object(self.volume.driver, 'create_cbt_snapshot',
                               return_value='snap-new') as mock_create:
            result = self.volume.create_cbt_snapshot(
                self.context, self.volume_obj, 'snap-new')
        self.assertEqual('snap-new', result)
        mock_create.assert_called_once_with(self.volume_obj, 'snap-new')

    def test_create_cbt_snapshot_returns_none_on_driver_error(self):
        with mock.patch.object(self.volume.driver, 'create_cbt_snapshot',
                               side_effect=Exception('boom')):
            result = self.volume.create_cbt_snapshot(
                self.context, self.volume_obj, 'snap-new')
        self.assertIsNone(result)

    def test_delete_cbt_snapshot_delegates_to_driver(self):
        with mock.patch.object(self.volume.driver,
                               'delete_cbt_snapshot') as mock_delete:
            self.volume.delete_cbt_snapshot(self.context, self.volume_obj,
                                            'snap-old')
        mock_delete.assert_called_once_with(self.volume_obj, 'snap-old')

    def test_delete_cbt_snapshot_swallows_driver_error(self):
        # Cleanup must never raise back to the backup manager.
        with mock.patch.object(self.volume.driver, 'delete_cbt_snapshot',
                               side_effect=Exception('boom')):
            self.volume.delete_cbt_snapshot(self.context, self.volume_obj,
                                            'snap-old')

    def test_base_driver_cbt_stubs_return_none(self):
        # The BaseVD stubs are the contract the manager relies on.
        self.assertIsNone(
            driver.BaseVD.get_cbt_extents(self.volume.driver, None, 'a', 'b'))
        self.assertIsNone(
            driver.BaseVD.create_cbt_snapshot(self.volume.driver, None, 'a'))
        self.assertIsNone(
            driver.BaseVD.delete_cbt_snapshot(self.volume.driver, None, 'a'))
