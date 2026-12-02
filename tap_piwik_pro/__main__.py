"""Piwik PRO entry point."""

from __future__ import annotations

from tap_piwik_pro.tap import TapPiwikPro

TapPiwikPro.cli()
