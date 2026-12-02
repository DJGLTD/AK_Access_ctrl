"""Normalization and search helpers for persistent vehicle detection history."""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Iterable

from .guest_access import normalize_license_plate


def normalize_anpr_event(event: dict[str, Any], *, event_id: str) -> dict[str, str]:
    """Keep only the normalized, useful metadata for a vehicle detection."""
    return {
        "event_id": str(event_id)[:64],
        "plate": normalize_license_plate(event.get("plate"))[:12],
        "timestamp": str(event.get("timestamp") or "")[:64],
        "direction": str(event.get("direction") or "")[:16],
        "camera_id": str(event.get("camera_id") or "")[:64],
        "camera_name": str(event.get("camera_name") or "")[:120],
        "result": str(event.get("result") or "unassigned")[:24],
        "user_id": str(event.get("user_id") or "")[:128],
        "user_name": str(event.get("user_name") or "")[:120],
    }


def build_vehicle_summary(events: Iterable[dict[str, Any]], query: str = "") -> list[dict[str, Any]]:
    """Group detections by plate and return recent vehicle summaries."""
    normalized_query = normalize_license_plate(query)
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        if not isinstance(event, dict):
            continue
        plate = normalize_license_plate(event.get("plate"))
        if plate and (not normalized_query or normalized_query in plate):
            grouped[plate].append(event)
    summaries = []
    for plate, items in grouped.items():
        latest = max(items, key=lambda item: str(item.get("timestamp") or ""))
        summaries.append({
            "plate": plate,
            "event_count": len(items),
            "last_seen": str(latest.get("timestamp") or ""),
            "last_direction": str(latest.get("direction") or ""),
            "last_camera": str(latest.get("camera_name") or ""),
            "user_name": str(latest.get("user_name") or ""),
        })
    return sorted(summaries, key=lambda item: item["last_seen"], reverse=True)

