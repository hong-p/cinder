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
   driver behind this volume implements CBT. A driver "supports CBT" by
   **overriding all three** of ``create_cbt_snapshot``, ``get_cbt_extents``
   and ``delete_cbt_snapshot`` on ``BaseVD`` -- there is no flag to set.
   Overriding only some of them is treated as no CBT support.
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
and the *next* backup is a CBT incremental again. **No vendor restore work is
required** -- CBT chunks carry real byte offsets and are layered by the
existing restore code. (The framework itself adds one restore-side step, a
zero-fill of the holes a sparse full backup omitted; that lives in the
chunked backup driver, not your volume driver.)

Methods to implement on the driver
==================================

All three live on ``cinder.volume.driver.BaseVD`` as no-op stubs. Override
the ones you need. **None of them may raise** -- return ``None`` on any
failure so the backup degrades gracefully instead of erroring.

``get_cbt_extents(self, volume, from_snapshot, to_snapshot, *window)``
    Required for CBT (all three methods must be overridden for the backend to
    count as CBT-capable).
    (``*window`` is the optional ``offset``/``length``/``marker``/``limit``
    keyword arguments documented under "Honour the window" below.)
    It is **side-effect-free**: both snapshots already exist (creation/
    deletion is done via ``create_cbt_snapshot``/``delete_cbt_snapshot``),
    so this method must **not** create or destroy snapshots. The same method
    backs both the incremental-backup path and the ``os-list_changed_blocks``
    volume action (REST API), which diffs two pre-existing Cinder snapshots.

    ``from_snapshot`` and ``to_snapshot`` are **backend snapshot
    identifiers**, and may be *either* form your driver produces: what
    ``create_cbt_snapshot`` returned for a backup reference point, **or** an
    ordinary Cinder snapshot's ``provider_id`` (used by the changed-blocks
    API, and by the in-use backup path described below). A single call may
    even mix the two -- e.g. ``from_snapshot`` a ``create_cbt_snapshot``
    result and ``to_snapshot`` a snapshot's ``provider_id``. **Your driver
    must resolve both forms identically**, so make ``create_cbt_snapshot``
    return the same identifier form your ``create_snapshot`` records in
    ``provider_id`` (for most drivers, the backend snapshot name).

    * Query the backend's CBT/diff API between ``from_snapshot`` and
      ``to_snapshot`` (do not create either). ``from_snapshot`` may be
      ``None``, meaning "enumerate all allocated blocks of ``to_snapshot``"
      (a full diff for an initial copy).
    * **Consolidate** adjacent extents of the same type before returning, to
      keep the list small enough to serialise over RPC.
    * Return a list of dicts, each::

        {'offset': <int byte offset from start of volume>,
         'length': <int byte length of the extent>,
         'exists': <bool: True = allocated/changed, must be shipped
                    (including a change from data to zero); False =
                    unallocated/sparse, safe to skip>}

      Extents with ``exists=False`` are skipped by the backup driver -- they
      are unallocated/sparse ranges that read back as zero. Report only such
      never-written ranges as ``exists=False``. A range that was *written*
      with zeros, or *overwritten* from data to zero, is allocated and
      changed: it MUST be reported ``exists=True`` and shipped, or the
      restore silently keeps the old data and is corrupted. When in doubt,
      report ``exists=True`` (correct but less sparse) rather than
      ``exists=False``.
    * Offsets/lengths are **byte** values relative to the start of the
      volume; they need not be aligned to any particular block size.
    * **Honour the window.** End the method by passing your raw extents
      through ``cinder.volume.volume_utils.window_cbt_page`` and returning
      the result::

          return volume_utils.window_cbt_page(extents, offset, length,
                                              marker, limit)

      The changed-blocks REST API uses ``offset``/``length`` (a byte range
      of interest) and ``marker``/``limit`` (pagination) so a caller can
      page through a large diff without the whole extent list crossing Oslo
      RPC or being held in memory on both ends. The helper applies the
      window uniformly and hides the "over-fetch one past ``limit`` so the
      API can detect further pages" detail, so you never have to reason
      about it. All four are ``None`` on the backup path, where the helper
      returns the list unchanged. If your backend's diff API accepts a byte
      range (e.g. Ceph ``diff_iterate`` or an array segment offset/length),
      you *may* additionally push ``offset``/``length`` down to it to avoid
      scanning the whole volume, but must still finish with the helper for
      exact clipping, ``marker`` handling and the page bound.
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
    Return the **same identifier form** an ordinary snapshot exposes via
    ``provider_id`` (see ``get_cbt_extents`` above), so both are
    interchangeable there.

    .. note::

       Set ``provider_id`` on the snapshots your ``create_snapshot`` returns.
       The changed-blocks REST API and the in-use backup path (below) pass an
       ordinary snapshot's ``provider_id`` into ``get_cbt_extents``; without
       it neither can diff against that snapshot.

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
* **In-use volumes:** when the volume is attached, cinder-backup already
  freezes a temporary snapshot to read a consistent image from. Rather than
  create a second reference snapshot on the live volume, the framework
  **adopts that temporary snapshot** as the CBT reference point and passes
  its ``provider_id`` as ``to_snapshot`` -- so its point-in-time is exactly
  what was backed up. This is why your driver must set ``provider_id`` on
  ordinary snapshots and resolve it the same way as a ``create_cbt_snapshot``
  result: an adopted snapshot from one backup becomes the ``from_snapshot``
  of the next. The framework manages the adopted snapshot's lifecycle
  (deleting it via the snapshot API once superseded); a fresh
  ``create_cbt_snapshot`` reference point is only created for backups of
  *available* (detached) volumes.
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

Reference implementation
========================

A minimal, fully commented worked example lives at
``cinder/tests/fake_cbt_driver.py`` (``FakeCBTVolumeDriver``), with tests in
``cinder/tests/unit/volume/drivers/test_fake_cbt_driver.py``. It models the
"backend" as an in-memory map of written blocks and implements the three
methods against it, so you can read the whole contract -- allocation-map
(``from_snapshot=None``) diffs, incremental diffs including the data->zero
case, snapshot lifecycle, extent consolidation, and the ``None`` failure
signal -- in one small file. Use it as a skeleton for a real driver.

Testing recommendations
=======================

* Unit-test your three methods in isolation (extent consolidation, the
  ``exists`` flag, ``None`` on failure, idempotent delete). See the
  reference tests above for the cases worth covering.
* Verify the bootstrap -> incremental -> incremental chain end to end and
  confirm a restore of the tip reproduces the volume bit-for-bit.
* Verify graceful fallback: make ``get_cbt_extents`` return ``None`` and
  confirm the backup still succeeds via the SHA/full path.
