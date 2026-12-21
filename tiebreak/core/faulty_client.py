"""Seeded faults for the Object Lock model: a wrapper that makes a correct store look like one with a known defect.

The Object Lock model found no safety violation on any store. To show that it can find one, each fault below is
seeded between the model and a store that behaves correctly, and the model is expected to report the matching
SAFETY class. The wrapper changes the requests a defective store would mishandle; the model does not know about it.

  governance_delete_without_bypass   every version delete is sent with the governance bypass, as if the store did
                                     not require it -> delete_allowed_on_protected / batch_delete_allowed_on_protected
  governance_shorten_without_bypass  every retention change is sent with the bypass -> retention_weakened
  explicit_retention_dropped         lock headers are stripped from uploads, copies and multipart uploads
                                     -> explicit_retention_missing
  legal_hold_not_stored              "legal hold ON" is acknowledged but never sent -> legal_hold_missing
  retention_extension_not_stored     a longer or stricter retention is acknowledged but never sent
                                     -> retention_not_applied
  plain_delete_destroys_version      a delete without a version id removes the current version instead of only adding
                                     a delete marker -> protected_version_vanished
  legal_hold_shortens_retention      a legal-hold request also cuts the version's retention to five minutes from now
                                     (the real store refuses this for COMPLIANCE) -> retention_weakened
"""

from __future__ import annotations

import datetime as dt

FAULTS = {
    "governance_delete_without_bypass": ("delete_allowed_on_protected", "batch_delete_allowed_on_protected"),
    "governance_shorten_without_bypass": ("retention_weakened",),
    "explicit_retention_dropped": ("explicit_retention_missing",),
    "legal_hold_not_stored": ("legal_hold_missing",),
    "retention_extension_not_stored": ("retention_not_applied",),
    "plain_delete_destroys_version": ("protected_version_vanished",),
    "legal_hold_shortens_retention": ("retention_weakened",),
}
_ACK = {"ResponseMetadata": {"HTTPStatusCode": 200}}


class FaultyClient:
    def __init__(self, inner, fault: str):
        assert fault in FAULTS, fault
        self._inner, self.fault = inner, fault

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def _strip_lock(self, kw: dict) -> dict:
        if self.fault == "explicit_retention_dropped":
            kw = {k: v for k, v in kw.items() if k not in ("ObjectLockMode", "ObjectLockRetainUntilDate")}
        return kw

    def put_object(self, **kw):
        return self._inner.put_object(**self._strip_lock(kw))

    def copy_object(self, **kw):
        return self._inner.copy_object(**self._strip_lock(kw))

    def create_multipart_upload(self, **kw):
        return self._inner.create_multipart_upload(**self._strip_lock(kw))

    def delete_object(self, **kw):
        if self.fault == "governance_delete_without_bypass" and "VersionId" in kw:
            kw["BypassGovernanceRetention"] = True
        if self.fault == "plain_delete_destroys_version" and "VersionId" not in kw:
            listing = self._inner.list_object_versions(Bucket=kw["Bucket"], Prefix=kw["Key"])
            for v in listing.get("Versions", []):
                if v["Key"] == kw["Key"] and v.get("IsLatest"):
                    try:  # what the defective store does first: the current version is removed for good
                        self._inner.delete_object(Bucket=kw["Bucket"], Key=kw["Key"], VersionId=v["VersionId"],
                                                  BypassGovernanceRetention=True)
                    except Exception:  # noqa: BLE001  (COMPLIANCE or legal hold: the real store refuses)
                        pass
        return self._inner.delete_object(**kw)

    def delete_objects(self, **kw):
        if self.fault == "governance_delete_without_bypass":
            kw["BypassGovernanceRetention"] = True
        return self._inner.delete_objects(**kw)

    def put_object_legal_hold(self, **kw):
        if self.fault == "legal_hold_not_stored" and kw.get("LegalHold", {}).get("Status") == "ON":
            return dict(_ACK)
        if self.fault == "legal_hold_shortens_retention":
            ver = {k: kw[k] for k in ("Bucket", "Key", "VersionId")}
            try:  # what the defective store also does: the version's retention is shortened
                cur = self._inner.get_object_retention(**ver)["Retention"]
                if cur.get("RetainUntilDate"):
                    soon = dt.datetime.now(dt.timezone.utc).replace(microsecond=0) + dt.timedelta(minutes=5)
                    self._inner.put_object_retention(**ver, Retention={"Mode": cur["Mode"], "RetainUntilDate": soon},
                                                     BypassGovernanceRetention=True)
            except Exception:  # noqa: BLE001  (no retention, or COMPLIANCE: the real store refuses)
                pass
        return self._inner.put_object_legal_hold(**kw)

    def put_object_retention(self, **kw):
        if self.fault == "governance_shorten_without_bypass":
            kw["BypassGovernanceRetention"] = True
        if self.fault == "retention_extension_not_stored":
            want = kw.get("Retention") or {}
            try:
                cur = self._inner.get_object_retention(Bucket=kw["Bucket"], Key=kw["Key"],
                                                       VersionId=kw["VersionId"]).get("Retention", {})
            except Exception:  # noqa: BLE001  (no retention yet)
                cur = {}
            longer = want.get("RetainUntilDate") and (not cur.get("RetainUntilDate")
                                                      or want["RetainUntilDate"] > cur["RetainUntilDate"])
            stricter = want.get("Mode") == "COMPLIANCE" and cur.get("Mode") != "COMPLIANCE"
            if want and (longer or stricter):
                return dict(_ACK)  # acknowledged, never stored
        return self._inner.put_object_retention(**kw)
