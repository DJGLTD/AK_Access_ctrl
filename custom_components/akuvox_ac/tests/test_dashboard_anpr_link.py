from pathlib import Path


def test_anpr_vehicle_search_link_is_hidden_without_anpr_device():
    www = Path(__file__).resolve().parents[1] / "www"
    dashboard = (www / "index.html").read_text(encoding="utf-8")

    assert 'data-anpr-history-link href="/akuvox-ac/anpr-history" hidden' in dashboard
    assert "const hasAnprCamera = configuredDevices.some" in dashboard
    assert "anprHistoryLink.hidden = !hasAnprCamera" in dashboard
    assert "String(d?.type || '').trim().toUpperCase() === 'ANPR'" in dashboard
