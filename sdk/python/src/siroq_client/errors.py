"""Exceptions raised by the Siroq Python SDK."""

from __future__ import annotations


class SiroqError(Exception):
    """Base exception for all Siroq SDK errors."""


class ValidationError(SiroqError):
    """Client-side canonical envelope validation error caught before network I/O."""


class PermanentError(SiroqError):
    """Permanent processing failure raised by a subscriber to route a message directly to DLQ."""
