==================================================================
Supporting Changed Block Tracking (CBT) backups in a volume driver
==================================================================

This note describes what a vendor volume driver must implement to take
advantage of the Changed Block Tracking (CBT) incremental backup framework
used by the chunked backup drivers (Swift, S3, Google, NFS, Ceph, ...).

The framework is *opt-in*. A driver that does nothing keeps the existing
behaviour: full backups scan the whole volume and incrementals are computed
by comparing per-block SHA256 hashes. CBT replaces that SHA comparison with
the backend's own changed-block API, so an incremental ships only the
extents the array reports as changed -- no full read, no hashing.

Overview of the flow
====================

1. ``cinder-backup`` asks ``cinder-volume`` (RPC ``supports_cbt``) whether the
   driver behind this volume implements CBT. A driver "supports CBT" purely
   by **overriding** ``BaseVD.get_cbt_extents`` -- there is no flag to set.
2. **Full backup (bootstrap):** the backup manager calls
   ``create_cbt_snapshot`` to establish an initial reference point, then runs
   a normal full backup but records that reference point in the backup's
   ``cbt_metadata``.
3. **Incremental backup:** the backup manager reads the parent backup's
   reference point, creates this backup's reference point via
   ``create_cbt_snapshot``, then calls ``get_cbt_extents(volume,
   from_snapshot, to_snapshot)`` to diff the two (existing) snapshots. The
   chunked driver ships only the returned extents and records ``to_snapshot``
   as the new reference point.
4. **Cleanup:** after a successful incremental the now-superseded
   ``from_snapshot`` is deleted via ``delete_cbt_snapshot``; if a backup is
   cancelled or errors, the freshly created snapshot is deleted instead.

If *any* step returns ``None`` / reports no support, the framework
transparently falls back. For a non-CBT parent it uses the existing SHA256
SHA-diff incremental. For a CBT parent whose diff cannot run (e.g. the
reference snapshot is gone) it **re-bootstraps**: this backup becomes a
one-off full scan that records a fresh reference point, so the chain recovers
and the *next* backup is a CBT incremental again. **Restore is unchanged** --
CBT chunks carry real byte offsets and are layered by the existing restore
code, so no restore-side work is required.

Methods to implement on the driver
==================================

All three live on ``cinder.volume.driver.BaseVD`` as no-op stubs. Override
the ones you need. **None of them may raise** -- return ``None`` on any
failure so the backup degrades gracefully instead of erroring.

``get_cbt_extents(self, volume, from_snapshot, to_snapshot)``
    Required for CBT (this is the method whose presence advertises support).
    It is **side-effect-free**: both snapshots already exist (creation/
    deletion is done via ``create_cbt_snapshot``/``delete_cbt_snapshot``),
    so this method must **not** create or destroy snapshots. The same method
    backs both the incremental-backup path and the ``volumes/changed_blocks``
    REST API, which diffs two pre-existing Cinder snapshots.

    * Query the backend's CBT/diff API between ``from_snapshot`` and
      ``to_snapshot`` (do not create either). ``from_snapshot`` may be
      ``None``, meaning "enumerate all allocated blocks of ``to_snapshot``"
      (a full diff for an initial copy).
    * **Consolidate** adjacent extents of the same type before returning, to
      keep the list small enough to serialise over RPC.
    * Return a list of dicts, each::

        {'offset': <int byte offset from start of volume>,
         'length': <int byte length of the extent>,
         'exists': <bool: True = contains data, False = zero/unwritten>}

      Extents with ``exists=False`` are skipped by the backup driver (sparse
      regions), so report unwritten/zeroed ranges as ``exists=False`` to save
      space.
    * Offsets/lengths are **byte** values relative to the start of the
      volume; they need not be aligned to any particular block size.
    * Return ``None`` if CBT is unavailable for this volume or the diff
      fails.

    .. warning::

       **Missing baseline is the critical safety case.** If ``from_snapshot``
       no longer exists on the array (deleted out-of-band, expired, lost in a
       failover, ...), you **must** return ``None`` -- never a guessed or
       partial diff. The framework treats ``None`` as "cannot diff" and
       recovers safely (see below); returning a wrong list would silently
       drop genuinely-changed blocks and corrupt the incremental. Returning
       "everything changed" is acceptable (correct, just inefficient), but
       returning ``None`` is preferred so the framework can recover the chain
       cleanly.

    .. note::

       Because this method does not create snapshots, there is nothing to
       roll back on failure -- just return ``None``. The backup manager owns
       ``to_snapshot`` (it created it via ``create_cbt_snapshot``) and will
       clean it up if the diff fails.

``create_cbt_snapshot(self, volume, snapshot)``
    Called on a *full* backup to bootstrap the chain. Create a backend
    snapshot identified by ``snapshot`` and return its identifier (normally
    ``snapshot``). Return ``None`` if you cannot establish a reference point
    (the backup then proceeds as a plain full backup with no CBT metadata).

``delete_cbt_snapshot(self, volume, snapshot)``
    Best-effort removal of a reference snapshot that has been superseded or
    orphaned. Treat an already-absent snapshot as success and **never raise**
    for the missing-snapshot case.

Reference-snapshot lifecycle (important)
========================================

The framework keeps one reference snapshot "alive" per backup chain -- the
one recorded on the latest backup. It assumes Cinder's normal
*incremental-forever, linear* chains (a new incremental always bases off the
latest backup). Concretely:

* Each backup that uses CBT owns the snapshot it created (``to_snapshot``).
* After a successful incremental, the parent's snapshot (``from_snapshot``)
  is deleted because nothing else needs it.
* Your ``create_cbt_snapshot`` / ``get_cbt_extents`` snapshots must persist
  on the backend until the framework asks to delete them. Do **not** use
  auto-expiring or temporary snapshots that the array might reap on its own.
  If a reference snapshot does disappear, the next backup is not lost: the
  framework re-bootstraps a fresh reference point (one full-scan backup) and
  the chain recovers automatically -- but you lose the CBT efficiency for
  that one backup, so durable snapshots are still strongly preferred.
* Choose snapshot names/identifiers that won't collide with user snapshots.
  The framework passes names of the form
  ``backup.<backup_id>.snap.<timestamp>``; you may use them verbatim or map
  them to your own scheme as long as the identifier you *return* is what you
  later accept in ``get_cbt_extents``/``delete_cbt_snapshot``.

RPC / upgrade
=============

The volume RPC API is bumped to **3.21** (``supports_cbt``,
``get_cbt_extents``, ``create_cbt_snapshot``, ``delete_cbt_snapshot``).
As usual, upgrade ``cinder-volume`` before ``cinder-backup``; until the
volume side speaks 3.21 the backup side simply falls back to full-scan
backups.

What you do *not* need to touch
===============================

* Restore code paths.
* The chunked backup drivers themselves (Swift/S3/Google/NFS/Ceph).
* Backup metadata / DB schema -- the reference point is stored by the
  framework in the backup's existing ``metadata`` field under the
  ``cbt_metadata`` key.

Testing recommendations
=======================

* Unit-test your three methods in isolation (extent consolidation, the
  ``exists`` flag, ``None`` on failure, idempotent delete).
* Verify the bootstrap -> incremental -> incremental chain end to end and
  confirm a restore of the tip reproduces the volume bit-for-bit.
* Verify graceful fallback: make ``get_cbt_extents`` return ``None`` and
  confirm the backup still succeeds via the SHA/full path.
