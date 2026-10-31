"""Compatibility composition for admission queue operations."""
from __future__ import annotations

from gateway.admission_shared import MAX_MODEL_KEY_LENGTH
from gateway.admission_queue_wait import AdmissionQueueWaitMixin
from gateway.admission_queue_release import AdmissionQueueReleaseMixin


class AdmissionQueueMixin(AdmissionQueueWaitMixin, AdmissionQueueReleaseMixin):
    """Combined queue API over ticket waits and fair release draining."""

