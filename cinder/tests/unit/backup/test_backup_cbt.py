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
"""Tests for the Changed Block Tracking (CBT) glue in the backup manager."""

import io
from unittest import mock

from oslo_serialization import jsonutils

from cinder.backup import manager
from cinder.objects import fields
from cinder.tests.unit.backup import test_backup
from cinder.tests.unit import fake_constants as fake


class CBTVolumeFileWrapperTestCase(test_backup.BaseBackupTest):

    def test_exposes_cbt_accessors(self):
        extents = [{'offset': 0, 'length': 4, 'exists': True}]
        wrapper = manager.CBTVolumeFileWrapper(
            mock.Mock(), extents, 'snap-new', 'ceph')
        self.assertEqual(extents, wrapper.get_cbt_extents())
        self.assertEqual('snap-new', wrapper.get_cbt_reference_point())
        self.assertEqual('ceph', wrapper.get_cbt_backend())

    def test_extents_may_be_none_for_bootstrap(self):
        wrapper = manager.CBTVolumeFileWrapper(
            mock.Mock(), None, 'snap-init', 'ceph')
        self.assertIsNone(wrapper.get_cbt_extents())

    def test_delegates_file_operations(self):
        backing = mock.Mock()
        backing.read.return_value = b'data'
        backing.tell.return_value = 7
        wrapper = manager.CBTVolumeFileWrapper(backing, [], 'snap', 'ceph')

        self.assertEqual(b'data', wrapper.read(4))
        backing.read.assert_called_once_with(4)
        wrapper.seek(10)
        backing.seek.assert_called_once_with(10)
        self.assertEqual(7, wrapper.tell())


class BackupManagerCBTTestCase(test_backup.BaseBackupTest):

    def setUp(self):
        super(BackupManagerCBTTestCase, self).setUp()
        self.volume = mock.Mock()
        self.volume.id = fake.VOLUME_ID
        self.volume.host = 'host@backend#pool'
        self.volume.size = 1
        self.rpcapi = self.backup_mgr.volume_rpcapi

    # --- _wrap_for_backup ------------------------------------------------

    def test_wrap_for_backup_without_cbt(self):
        result = self.backup_mgr._wrap_for_backup(io.BytesIO(b''), None)
        self.assertNotIsInstance(result, manager.CBTVolumeFileWrapper)

    def test_wrap_for_backup_with_cbt(self):
        extents = [{'offset': 0, 'length': 4, 'exists': True}]
        cbt_info = {'extents': extents, 'to_snapshot': 'snap-new',
                    'backend': 'ceph'}
        result = self.backup_mgr._wrap_for_backup(io.BytesIO(b''), cbt_info)
        self.assertIsInstance(result, manager.CBTVolumeFileWrapper)
        self.assertEqual(extents, result.get_cbt_extents())
        self.assertEqual('snap-new', result.get_cbt_reference_point())
        self.assertEqual('ceph', result.get_cbt_backend())

    # --- _get_cbt_backup_info: capability gate ---------------------------

    def test_get_cbt_backup_info_unsupported(self):
        backup = self._create_backup_db_entry(volume_id=self.volume.id)
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=False):
            self.assertIsNone(self.backup_mgr._get_cbt_backup_info(
                self.ctxt, backup, self.volume))

    def test_get_cbt_backup_info_supports_cbt_raises(self):
        backup = self._create_backup_db_entry(volume_id=self.volume.id)
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               side_effect=Exception('rpc down')):
            self.assertIsNone(self.backup_mgr._get_cbt_backup_info(
                self.ctxt, backup, self.volume))

    # --- _get_cbt_backup_info: bootstrap (full backup) -------------------

    def test_get_cbt_backup_info_bootstrap_sparse(self):
        # The driver answers the allocation-map query (from_snapshot=None),
        # so the full backup is sparse: only the written extents are shipped.
        backup = self._create_backup_db_entry(volume_id=self.volume.id)
        extents = [{'offset': 0, 'length': 4, 'exists': True}]
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                                  return_value='snap-init') as mock_create, \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  return_value=extents) as mock_get:
            info = self.backup_mgr._get_cbt_backup_info(
                self.ctxt, backup, self.volume)

        mock_create.assert_called_once()
        # The allocation map is fetched by diffing against an empty baseline.
        mock_get.assert_called_once_with(
            self.ctxt, self.volume, None, 'snap-init')
        self.assertEqual('bootstrap-sparse', info['mode'])
        self.assertEqual(extents, info['extents'])
        self.assertIsNone(info['superseded_snapshot'])
        self.assertEqual('snap-init', info['to_snapshot'])
        self.assertEqual('host@backend', info['backend'])

    def test_get_cbt_backup_info_bootstrap_dense_when_no_map(self):
        # The driver cannot return a full allocation map (get_cbt_extents
        # returns None), so we fall back to a dense full scan while still
        # recording the reference point.
        backup = self._create_backup_db_entry(volume_id=self.volume.id)
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                                  return_value='snap-init') as mock_create, \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  return_value=None):
            info = self.backup_mgr._get_cbt_backup_info(
                self.ctxt, backup, self.volume)

        mock_create.assert_called_once()
        self.assertEqual('bootstrap', info['mode'])
        self.assertIsNone(info['extents'])
        self.assertIsNone(info['superseded_snapshot'])
        self.assertEqual('snap-init', info['to_snapshot'])
        self.assertEqual('host@backend', info['backend'])

    def test_get_cbt_backup_info_bootstrap_dense_when_map_raises(self):
        # An RPC failure on the allocation-map query must not abort the
        # backup: it falls back to a dense full scan.
        backup = self._create_backup_db_entry(volume_id=self.volume.id)
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                                  return_value='snap-init'), \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  side_effect=Exception('rpc down')):
            info = self.backup_mgr._get_cbt_backup_info(
                self.ctxt, backup, self.volume)

        self.assertEqual('bootstrap', info['mode'])
        self.assertIsNone(info['extents'])

    def test_get_cbt_backup_info_bootstrap_driver_returns_none(self):
        backup = self._create_backup_db_entry(volume_id=self.volume.id)
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                                  return_value=None):
            self.assertIsNone(self.backup_mgr._get_cbt_backup_info(
                self.ctxt, backup, self.volume))

    def test_get_cbt_backup_info_bootstrap_create_raises(self):
        backup = self._create_backup_db_entry(volume_id=self.volume.id)
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                                  side_effect=Exception('boom')):
            self.assertIsNone(self.backup_mgr._get_cbt_backup_info(
                self.ctxt, backup, self.volume))

    # --- _get_cbt_backup_info: incremental -------------------------------

    def _make_parent_and_child(self, cbt_metadata):
        metadata = {}
        if cbt_metadata is not None:
            metadata['cbt_metadata'] = cbt_metadata
        parent = self._create_backup_db_entry(volume_id=self.volume.id,
                                              metadata=metadata)
        child = self._create_backup_db_entry(volume_id=self.volume.id,
                                             parent_id=parent.id)
        return parent, child

    def test_get_cbt_backup_info_incremental(self):
        cbt_meta = jsonutils.dumps({'reference_snapshot': 'snap-old',
                                    'cbt_backend': 'ceph'})
        parent, child = self._make_parent_and_child(cbt_meta)
        extents = [{'offset': 0, 'length': 4096, 'exists': True}]
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                                  return_value='snap-new') as mock_create, \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  return_value=extents) as mock_get:
            info = self.backup_mgr._get_cbt_backup_info(
                self.ctxt, child, self.volume)

        # The new reference snapshot is created before the (side-effect-free)
        # diff is computed against the parent's reference point.
        mock_create.assert_called_once()
        _, _, from_snap, to_snap = mock_get.call_args[0]
        self.assertEqual('snap-old', from_snap)
        self.assertEqual('incremental', info['mode'])
        self.assertEqual(extents, info['extents'])
        # The parent's reference point is the one this backup supersedes.
        self.assertEqual('snap-old', info['superseded_snapshot'])
        self.assertEqual(to_snap, info['to_snapshot'])
        self.assertEqual('ceph', info['backend'])

    def test_get_cbt_backup_info_incremental_no_reference(self):
        # Parent recorded no CBT metadata at all (a non-CBT backup with a
        # SHA256 file): use the normal SHA-diff path, do NOT re-bootstrap.
        parent, child = self._make_parent_and_child(None)
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi,
                                  'get_cbt_extents') as mock_get, \
                mock.patch.object(self.rpcapi,
                                  'create_cbt_snapshot') as mock_create:
            self.assertIsNone(self.backup_mgr._get_cbt_backup_info(
                self.ctxt, child, self.volume))
        mock_get.assert_not_called()
        mock_create.assert_not_called()

    # --- recovery: parent IS a CBT backup but the diff cannot run --------
    # In every such case we re-bootstrap a fresh reference point rather than
    # degrading the chain to full-scan SHA incrementals.

    def _assert_rebootstrap(self, cbt_metadata, expected_superseded,
                            get_cbt_extents_kwargs):
        parent, child = self._make_parent_and_child(cbt_metadata)
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                                  return_value='snap-rebootstrap') \
                as mock_create, \
                mock.patch.object(self.rpcapi, 'delete_cbt_snapshot'), \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  **get_cbt_extents_kwargs):
            info = self.backup_mgr._get_cbt_backup_info(
                self.ctxt, child, self.volume)
        # create_cbt_snapshot runs at least once for the re-bootstrap (and,
        # when the diff itself failed, once more for the original attempt).
        mock_create.assert_called()
        self.assertEqual('bootstrap', info['mode'])
        self.assertIsNone(info['extents'])
        self.assertEqual('snap-rebootstrap', info['to_snapshot'])
        self.assertEqual(expected_superseded, info['superseded_snapshot'])
        return info

    def test_rebootstrap_when_extents_none(self):
        # e.g. the reference snapshot was deleted on the array.
        cbt_meta = jsonutils.dumps({'reference_snapshot': 'snap-old'})
        self._assert_rebootstrap(cbt_meta, 'snap-old',
                                 {'return_value': None})

    def test_rebootstrap_when_extents_raises(self):
        cbt_meta = jsonutils.dumps({'reference_snapshot': 'snap-old'})
        self._assert_rebootstrap(cbt_meta, 'snap-old',
                                 {'side_effect': Exception('boom')})

    def test_rebootstrap_when_missing_reference(self):
        cbt_meta = jsonutils.dumps({'cbt_backend': 'ceph'})
        info = self._assert_rebootstrap(cbt_meta, None,
                                        {'return_value': None})
        # get_cbt_extents is never reached when there is no reference.
        self.assertIsNone(info['superseded_snapshot'])

    def test_rebootstrap_when_bad_json(self):
        # Corrupt metadata: re-bootstrap, but the stale snapshot name is
        # unknown so there is nothing to mark as superseded.
        self._assert_rebootstrap('not-json{', None, {'return_value': None})

    def test_rebootstrap_create_snapshot_fails_falls_back(self):
        # If re-bootstrap itself cannot create a snapshot we give up on CBT
        # and let the chunked driver fall back (promote to full).
        cbt_meta = jsonutils.dumps({'reference_snapshot': 'snap-old'})
        parent, child = self._make_parent_and_child(cbt_meta)
        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  return_value=None), \
                mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                                  return_value=None):
            self.assertIsNone(self.backup_mgr._get_cbt_backup_info(
                self.ctxt, child, self.volume))

    # --- _cleanup_cbt_snapshots ------------------------------------------

    def test_cleanup_noop_without_cbt_info(self):
        backup = self._create_backup_db_entry(volume_id=self.volume.id)
        with mock.patch.object(self.rpcapi,
                               'delete_cbt_snapshot') as mock_del:
            self.backup_mgr._cleanup_cbt_snapshots(
                self.ctxt, self.volume, backup, None)
        mock_del.assert_not_called()

    def test_cleanup_success_drops_superseded_snapshot(self):
        backup = self._create_backup_db_entry(
            volume_id=self.volume.id, status=fields.BackupStatus.CREATING)
        cbt_info = {'mode': 'incremental', 'superseded_snapshot': 'snap-old',
                    'to_snapshot': 'snap-new', 'backend': 'ceph',
                    'extents': []}
        with mock.patch.object(self.rpcapi,
                               'delete_cbt_snapshot') as mock_del:
            self.backup_mgr._cleanup_cbt_snapshots(
                self.ctxt, self.volume, backup, cbt_info)
        mock_del.assert_called_once_with(self.ctxt, self.volume, 'snap-old')

    def test_cleanup_bootstrap_success_keeps_snapshot(self):
        backup = self._create_backup_db_entry(
            volume_id=self.volume.id, status=fields.BackupStatus.CREATING)
        cbt_info = {'mode': 'bootstrap', 'superseded_snapshot': None,
                    'to_snapshot': 'snap-init', 'backend': 'ceph',
                    'extents': None}
        with mock.patch.object(self.rpcapi,
                               'delete_cbt_snapshot') as mock_del:
            self.backup_mgr._cleanup_cbt_snapshots(
                self.ctxt, self.volume, backup, cbt_info)
        mock_del.assert_not_called()

    def test_cleanup_rebootstrap_success_drops_stale_snapshot(self):
        # A recovery re-bootstrap supersedes the stale reference point.
        backup = self._create_backup_db_entry(
            volume_id=self.volume.id, status=fields.BackupStatus.CREATING)
        cbt_info = {'mode': 'bootstrap', 'superseded_snapshot': 'snap-old',
                    'to_snapshot': 'snap-rebootstrap', 'backend': 'ceph',
                    'extents': None}
        with mock.patch.object(self.rpcapi,
                               'delete_cbt_snapshot') as mock_del:
            self.backup_mgr._cleanup_cbt_snapshots(
                self.ctxt, self.volume, backup, cbt_info)
        mock_del.assert_called_once_with(self.ctxt, self.volume, 'snap-old')

    def test_cleanup_cancelled_drops_orphan_snapshot(self):
        backup = self._create_backup_db_entry(
            volume_id=self.volume.id, status=fields.BackupStatus.DELETING)
        cbt_info = {'mode': 'incremental', 'superseded_snapshot': 'snap-old',
                    'to_snapshot': 'snap-new', 'backend': 'ceph',
                    'extents': []}
        with mock.patch.object(self.rpcapi,
                               'delete_cbt_snapshot') as mock_del:
            self.backup_mgr._cleanup_cbt_snapshots(
                self.ctxt, self.volume, backup, cbt_info)
        # The freshly created (now orphaned) snapshot is removed instead.
        mock_del.assert_called_once_with(self.ctxt, self.volume, 'snap-new')

    def test_cleanup_error_drops_orphan_snapshot(self):
        backup = self._create_backup_db_entry(
            volume_id=self.volume.id, status=fields.BackupStatus.ERROR)
        cbt_info = {'mode': 'bootstrap', 'superseded_snapshot': None,
                    'to_snapshot': 'snap-init', 'backend': 'ceph',
                    'extents': None}
        with mock.patch.object(self.rpcapi,
                               'delete_cbt_snapshot') as mock_del:
            self.backup_mgr._cleanup_cbt_snapshots(
                self.ctxt, self.volume, backup, cbt_info)
        mock_del.assert_called_once_with(self.ctxt, self.volume, 'snap-init')

    def test_cleanup_never_raises(self):
        backup = self._create_backup_db_entry(
            volume_id=self.volume.id, status=fields.BackupStatus.CREATING)
        cbt_info = {'mode': 'incremental', 'superseded_snapshot': 'snap-old',
                    'to_snapshot': 'snap-new', 'backend': 'ceph',
                    'extents': []}
        with mock.patch.object(self.rpcapi, 'delete_cbt_snapshot',
                               side_effect=Exception('boom')):
            # Must not propagate.
            self.backup_mgr._cleanup_cbt_snapshots(
                self.ctxt, self.volume, backup, cbt_info)
