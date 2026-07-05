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
import os
from unittest import mock

from oslo_serialization import jsonutils

from cinder.backup import chunkeddriver
from cinder.backup import manager
from cinder import objects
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

    def test_delegates_unknown_file_operations(self):
        # Any file op the wrapper does not implement explicitly is delegated
        # to the wrapped device file, so the wrapper stays transparent.
        backing = mock.Mock()
        backing.flush.return_value = 'flushed'
        wrapper = manager.CBTVolumeFileWrapper(backing, [], 'snap', 'ceph')
        self.assertEqual('flushed', wrapper.flush())
        backing.flush.assert_called_once_with()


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
        self.assertEqual('ceph', info['backend'])
        # Regression guard: create_cbt_snapshot is passed a generated name
        # hint but RETURNS the backend id ('snap-new'); the diff and the
        # recorded reference point must both use that returned id, never the
        # hint -- otherwise incrementals silently re-bootstrap on any driver
        # that maps the hint to a different backend id (LVM, Pure).
        name_hint = mock_create.call_args[0][2]
        self.assertNotEqual('snap-new', name_hint)
        self.assertEqual('snap-new', to_snap)
        self.assertEqual('snap-new', info['to_snapshot'])

    def test_incremental_create_snapshot_raises_returns_none(self):
        # Regression: a raising create_cbt_snapshot must not raise
        # UnboundLocalError -- it returns None so the caller re-bootstraps,
        # and the diff is never attempted.
        cbt_meta = jsonutils.dumps({'reference_snapshot': 'snap-old',
                                    'cbt_backend': 'ceph'})
        _, child = self._make_parent_and_child(cbt_meta)
        with mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                               side_effect=Exception('boom')), \
                mock.patch.object(self.rpcapi, 'delete_cbt_snapshot'), \
                mock.patch.object(self.rpcapi, 'get_cbt_extents') as mock_get:
            result = self.backup_mgr._incremental_cbt(
                self.ctxt, child, self.volume, 'ceph', cbt_meta)
        self.assertIsNone(result)
        mock_get.assert_not_called()

    def test_incremental_diff_none_deletes_orphan_ref(self):
        # Regression: when the diff cannot run after the reference snapshot
        # was created, that orphan (the driver-returned id) must be deleted,
        # not leaked.
        cbt_meta = jsonutils.dumps({'reference_snapshot': 'snap-old',
                                    'cbt_backend': 'ceph'})
        _, child = self._make_parent_and_child(cbt_meta)
        with mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                               return_value='snap-new'), \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  return_value=None), \
                mock.patch.object(self.rpcapi, 'delete_cbt_snapshot') \
                as mock_del:
            result = self.backup_mgr._incremental_cbt(
                self.ctxt, child, self.volume, 'ceph', cbt_meta)
        self.assertIsNone(result)
        mock_del.assert_called_once_with(self.ctxt, self.volume, 'snap-new')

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

    def test_get_cbt_backup_info_skips_clone_or_snapshot_backup(self):
        # A temp clone (not diffable) or a user snapshot backup (must not be
        # retained) cannot serve as an adoptable reference, so CBT is skipped
        # without even consulting supports_cbt.
        for attr in ('temp_volume_id', 'snapshot_id'):
            backup = mock.Mock(id=fake.BACKUP_ID, temp_snapshot_id=None,
                               temp_volume_id=None, snapshot_id=None,
                               parent_id=None)
            setattr(backup, attr, 'frozen-source')
            with mock.patch.object(self.rpcapi, 'supports_cbt') as mock_sup:
                self.assertIsNone(self.backup_mgr._get_cbt_backup_info(
                    self.ctxt, backup, self.volume))
            mock_sup.assert_not_called()

    def test_get_cbt_backup_info_skips_temp_snapshot_without_provider(self):
        backup = mock.Mock(id=fake.BACKUP_ID, temp_snapshot_id='ts',
                           temp_volume_id=None, snapshot_id=None,
                           parent_id=None)
        snap = mock.Mock(id='ts', provider_id=None)
        with mock.patch.object(objects.Snapshot, 'get_by_id',
                               return_value=snap), \
                mock.patch.object(self.rpcapi, 'supports_cbt') as mock_sup:
            self.assertIsNone(self.backup_mgr._get_cbt_backup_info(
                self.ctxt, backup, self.volume))
        mock_sup.assert_not_called()

    def test_bootstrap_adopts_temp_snapshot_as_reference(self):
        # In-use full backup: the temp snapshot is adopted as the reference
        # (no new create_cbt_snapshot), and its Cinder id is recorded so
        # cleanup can delete it via the snapshot API.
        backup = mock.Mock(id=fake.BACKUP_ID, temp_snapshot_id='ts',
                           temp_volume_id=None, snapshot_id=None,
                           parent_id=None)
        snap = mock.Mock(id='ts-cinder', provider_id='backend-snap')
        with mock.patch.object(objects.Snapshot, 'get_by_id',
                               return_value=snap), \
                mock.patch.object(self.rpcapi, 'supports_cbt',
                                  return_value=True), \
                mock.patch.object(self.rpcapi,
                                  'create_cbt_snapshot') as mock_create, \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  return_value=[]) as mock_get:
            info = self.backup_mgr._get_cbt_backup_info(
                self.ctxt, backup, self.volume)
        mock_create.assert_not_called()
        # The diff/allocation-map is taken against the adopted snapshot's
        # backend id.
        _, _, from_snap, to_snap = mock_get.call_args[0]
        self.assertIsNone(from_snap)
        self.assertEqual('backend-snap', to_snap)
        self.assertEqual('backend-snap', info['to_snapshot'])
        self.assertEqual('ts-cinder', info['reference_cinder_snapshot_id'])

    def test_incremental_adopts_temp_snapshot_and_supersedes_parent(self):
        cbt_meta = jsonutils.dumps({'reference_snapshot': 'parent-backend',
                                    'reference_snapshot_cinder_id': 'p-cinder',
                                    'cbt_backend': 'ceph'})
        parent, child = self._make_parent_and_child(cbt_meta)
        child.temp_snapshot_id = 'ts'
        child.save()
        snap = mock.Mock(id='ts-cinder', provider_id='backend-snap')
        extents = [{'offset': 0, 'length': 4096, 'exists': True}]
        with mock.patch.object(objects.Snapshot, 'get_by_id',
                               return_value=snap), \
                mock.patch.object(self.rpcapi, 'supports_cbt',
                                  return_value=True), \
                mock.patch.object(self.rpcapi,
                                  'create_cbt_snapshot') as mock_create, \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  return_value=extents) as mock_get:
            info = self.backup_mgr._get_cbt_backup_info(
                self.ctxt, child, self.volume)
        mock_create.assert_not_called()
        _, _, from_snap, to_snap = mock_get.call_args[0]
        self.assertEqual('parent-backend', from_snap)
        self.assertEqual('backend-snap', to_snap)
        self.assertEqual('ts-cinder', info['reference_cinder_snapshot_id'])
        # The superseded parent carries its Cinder id so cleanup deletes it
        # via the snapshot API.
        self.assertEqual('parent-backend', info['superseded_snapshot'])
        self.assertEqual('p-cinder', info['superseded_cinder_snapshot_id'])

    def test_cleanup_deletes_superseded_via_snapshot_api(self):
        # A superseded reference that is an adopted Cinder snapshot is deleted
        # through the snapshot API, not delete_cbt_snapshot.
        backup = mock.Mock(id=fake.BACKUP_ID,
                           status=fields.BackupStatus.AVAILABLE)
        cbt_info = {'to_snapshot': 'new-backend',
                    'reference_cinder_snapshot_id': 'new-cinder',
                    'superseded_snapshot': 'old-backend',
                    'superseded_cinder_snapshot_id': 'old-cinder'}
        snap = mock.Mock(id='old-cinder')
        with mock.patch.object(objects.Snapshot, 'get_by_id',
                               return_value=snap), \
                mock.patch.object(self.rpcapi, 'delete_snapshot') as mock_ds, \
                mock.patch.object(self.rpcapi,
                                  'delete_cbt_snapshot') as mock_dcbt:
            self.backup_mgr._cleanup_cbt_snapshots(
                self.ctxt, self.volume, backup, cbt_info)
        mock_ds.assert_called_once()
        mock_dcbt.assert_not_called()

    def test_cleanup_on_cancel_leaves_adopted_snapshot(self):
        # On cancel/error the adopted temp snapshot is still owned by the
        # temp-snapshot cleanup, so CBT cleanup must not touch it.
        backup = mock.Mock(id=fake.BACKUP_ID,
                           status=fields.BackupStatus.ERROR)
        cbt_info = {'to_snapshot': 'new-backend',
                    'reference_cinder_snapshot_id': 'new-cinder',
                    'superseded_snapshot': None,
                    'superseded_cinder_snapshot_id': None}
        with mock.patch.object(self.rpcapi, 'delete_snapshot') as mock_ds, \
                mock.patch.object(self.rpcapi,
                                  'delete_cbt_snapshot') as mock_dcbt:
            self.backup_mgr._cleanup_cbt_snapshots(
                self.ctxt, self.volume, backup, cbt_info)
        mock_ds.assert_not_called()
        mock_dcbt.assert_not_called()

    def test_release_cbt_reference_deletes_recorded_reference(self):
        # delete_backup releases the reference the backup holds: an adopted
        # snapshot via the snapshot API, a driver reference via
        # delete_cbt_snapshot.
        adopted = mock.Mock(metadata={'cbt_metadata': jsonutils.dumps(
            {'reference_snapshot': 'b', 'reference_snapshot_cinder_id': 'c'})})
        driver_ref = mock.Mock(metadata={'cbt_metadata': jsonutils.dumps(
            {'reference_snapshot': 'b'})}, volume_id=fake.VOLUME_ID,
            id=fake.BACKUP_ID)
        adopted.volume_id = fake.VOLUME_ID
        adopted.id = fake.BACKUP_ID
        with mock.patch.object(objects.Volume, 'get_by_id',
                               return_value=self.volume), \
                mock.patch.object(objects.Snapshot, 'get_by_id',
                                  return_value=mock.Mock(id='c')), \
                mock.patch.object(self.rpcapi, 'delete_snapshot') as mock_ds, \
                mock.patch.object(self.rpcapi,
                                  'delete_cbt_snapshot') as mock_dcbt:
            self.backup_mgr._release_cbt_reference(self.ctxt, adopted)
            self.backup_mgr._release_cbt_reference(self.ctxt, driver_ref)
        mock_ds.assert_called_once()
        mock_dcbt.assert_called_once()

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

    def test_rebootstrap_forces_dense_even_if_allocation_map_available(self):
        # Regression: a recovery re-bootstrap keeps its parent_id, so on
        # restore it is layered on the parent.  It must therefore be a DENSE
        # full scan, never a sparse allocation-map backup -- a sparse one
        # would omit regions deallocated since the parent and leave the
        # parent's stale data in place (and the chunked driver would not even
        # flag it sparse for zero-fill because it has a parent).  Force the
        # incremental diff to fail while the allocation-map query WOULD
        # succeed, and assert we still do a dense scan and never issue the
        # allocation-map (from_snapshot=None) request.
        cbt_meta = jsonutils.dumps({'reference_snapshot': 'snap-old'})
        parent, child = self._make_parent_and_child(cbt_meta)
        alloc_map = [{'offset': 0, 'length': 4096, 'exists': True}]

        def fake_extents(ctxt, volume, from_snapshot, to_snapshot, **kwargs):
            # Incremental diff (real base) fails; allocation map would work.
            return None if from_snapshot is not None else alloc_map

        with mock.patch.object(self.rpcapi, 'supports_cbt',
                               return_value=True), \
                mock.patch.object(self.rpcapi, 'create_cbt_snapshot',
                                  return_value='snap-rebootstrap'), \
                mock.patch.object(self.rpcapi, 'delete_cbt_snapshot'), \
                mock.patch.object(self.rpcapi, 'get_cbt_extents',
                                  side_effect=fake_extents) as mock_get:
            info = self.backup_mgr._get_cbt_backup_info(
                self.ctxt, child, self.volume)

        self.assertEqual('bootstrap', info['mode'])
        self.assertIsNone(info['extents'])
        self.assertEqual('snap-rebootstrap', info['to_snapshot'])
        self.assertEqual('snap-old', info['superseded_snapshot'])
        # The allocation-map request (from_snapshot=None) must never be made
        # for a recovery backup.
        for call in mock_get.call_args_list:
            self.assertIsNotNone(call.args[2])

    # --- continue_backup: CBT only engages for a chunked service ---------

    def _run_continue_backup_with_service(self, backup_service):
        """Drive continue_backup with a given backup service; spy on CBT.

        Returns the ``_get_cbt_backup_info`` spy so a caller can assert
        whether CBT was engaged.
        """
        vol_id = self._create_volume_db_entry(size=1)
        backup = self._create_backup_db_entry(
            volume_id=vol_id, status=fields.BackupStatus.CREATING)
        vol = objects.Volume.get_by_id(self.ctxt, vol_id)
        device = objects.BackupDeviceInfo.from_primitive(
            {'backup_device': vol, 'secure_enabled': False,
             'is_snapshot': False}, self.ctxt,
            ['admin_metadata', 'metadata'])
        self.mock_object(self.backup_mgr, '_attach_device',
                         return_value={'device': {'path': '/dev/null'}})
        self.mock_object(self.backup_mgr, '_detach_device')
        self.mock_object(self.backup_mgr, '_finish_backup')
        self.mock_object(
            self.backup_mgr,
            '_cleanup_temp_volumes_snapshots_when_backup_created')
        self.mock_object(self.backup_mgr, 'service',
                         return_value=backup_service)
        spy = self.mock_object(self.backup_mgr, '_get_cbt_backup_info',
                               return_value=None)
        with mock.patch.object(os.path, 'isdir', return_value=False), \
                mock.patch('builtins.open', mock.mock_open()), \
                mock.patch('cinder.utils.temporary_chown'), \
                mock.patch('cinder.volume.volume_utils.'
                           'brick_get_connector_properties',
                           return_value={}):
            self.backup_mgr.continue_backup(self.ctxt, backup, device)
        return spy

    def test_continue_backup_engages_cbt_for_chunked_service(self):
        chunked = mock.Mock(spec=chunkeddriver.ChunkedBackupDriver)
        chunked.backup.return_value = {}
        spy = self._run_continue_backup_with_service(chunked)
        spy.assert_called_once()

    def test_continue_backup_skips_cbt_for_non_chunked_service(self):
        # e.g. the Ceph RBD backup driver, which would ignore the extent list
        # and never record the reference point -- engaging CBT would leak the
        # created/adopted reference snapshot.
        non_chunked = mock.Mock()
        non_chunked.backup.return_value = {}
        spy = self._run_continue_backup_with_service(non_chunked)
        spy.assert_not_called()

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
