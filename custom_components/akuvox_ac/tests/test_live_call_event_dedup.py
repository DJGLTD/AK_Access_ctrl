from pathlib import Path


def test_call_log_duplicates_are_collapsed_only_for_matching_calls_within_five_seconds():
    www = Path(__file__).resolve().parents[1] / "www"
    desktop = (www / "index.html").read_text(encoding="utf-8")
    mobile = (www / "index-mob.html").read_text(encoding="utf-8")

    for html in (desktop, mobile):
        assert "function removeDuplicateCallEvents(events)" in html
        assert "firstSource !== 'call_log'" in html
        assert "otherSource === 'call_log'" in html
        assert "contact !== otherContact" in html
        assert "Math.abs(firstTime - otherTime) > 5000" in html
        assert "Number(first._t) * 1000" in html
        assert "firstDevice !== otherDevice" in html
        assert "const visibleEvents = removeDuplicateCallEvents(events);" in html
        assert "info.category === 'call' ? 'ok' : classifyEvent" in html
