from pathlib import Path


def test_desktop_settings_navigation_hides_inactive_sections():
    settings = (Path(__file__).resolve().parents[1] / "www" / "settings.html").read_text(encoding="utf-8")

    assert 'aria-label="Settings sections"' in settings
    assert "function initSettingsSectionNavigation()" in settings
    assert "sections.forEach((item) => { item.hidden = item !== section; });" in settings
    assert "window.addEventListener('hashchange', activateFromHash)" in settings
    for section_id in ("accessSettings", "systemSettings", "userSettings", "diagnosticsSettings"):
        assert f'id="{section_id}"' in settings


def test_mobile_settings_navigation_filters_cards_by_active_section():
    settings = (Path(__file__).resolve().parents[1] / "www" / "settings-mob.html").read_text(encoding="utf-8")

    assert 'aria-label="Settings sections"' in settings
    assert 'id="settingsContent" role="region"' in settings
    assert "function initSettingsSectionNavigation()" in settings
    assert "cards.forEach((card) => { card.hidden = card.dataset.settingsGroup !== group; });" in settings
    for group in ("access", "system", "users", "diagnostics"):
        assert f'data-settings-group="{group}"' in settings
