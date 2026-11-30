import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))

import alerts  # noqa: E402


def fake_context(error="boom"):
    ti = SimpleNamespace(dag_id="market_prices_daily", task_id="validate", try_number=1,
                         log_url="http://localhost:8080/log?x=1")
    return {"task_instance": ti, "run_id": "manual__2026-11-29", "exception": error}


class Resp:
    def raise_for_status(self):
        pass


def clear_env(monkeypatch):
    for k in ("ALERT_TELEGRAM_BOT_TOKEN", "ALERT_TELEGRAM_CHAT_ID", "ALERT_SLACK_WEBHOOK_URL",
              "ALERT_EMAIL_TO", "ALERT_SMTP_USER", "ALERT_SMTP_PASSWORD", "ALERT_SMTP_HOST",
              "ALERT_SMTP_PORT", "ALERT_EMAIL_FROM"):
        monkeypatch.delenv(k, raising=False)


def test_message_contains_key_details():
    msg = alerts.build_message(fake_context("price -1 invalid"))
    for part in ("market_prices_daily", "validate", "manual__2026-11-29", "price -1 invalid", "localhost:8080"):
        assert part in msg


def test_long_error_is_truncated():
    msg = alerts.build_message(fake_context("x" * 5000))
    assert len(msg) < 1000


def test_no_channels_configured_sends_nothing(monkeypatch):
    clear_env(monkeypatch)
    calls = []
    monkeypatch.setattr(alerts.requests, "post", lambda *a, **k: calls.append(a) or Resp())
    assert alerts.send_alert("hi") == 0
    assert calls == []


def test_telegram_and_slack_both_called(monkeypatch):
    clear_env(monkeypatch)
    monkeypatch.setenv("ALERT_TELEGRAM_BOT_TOKEN", "TOKEN123")
    monkeypatch.setenv("ALERT_TELEGRAM_CHAT_ID", "42")
    monkeypatch.setenv("ALERT_SLACK_WEBHOOK_URL", "https://hooks.slack.test/abc")
    urls = []
    monkeypatch.setattr(alerts.requests, "post", lambda url, **k: urls.append(url) or Resp())
    assert alerts.send_alert("hi") == 2
    assert any("api.telegram.org/botTOKEN123/sendMessage" in u for u in urls)
    assert "https://hooks.slack.test/abc" in urls


def test_failure_in_sender_never_raises_and_does_not_leak_token(monkeypatch, caplog):
    clear_env(monkeypatch)
    monkeypatch.setenv("ALERT_TELEGRAM_BOT_TOKEN", "SECRETTOKEN")
    monkeypatch.setenv("ALERT_TELEGRAM_CHAT_ID", "42")

    def boom(url, **k):
        raise RuntimeError(f"connection failed for {url}")

    monkeypatch.setattr(alerts.requests, "post", boom)
    assert alerts.send_alert("hi") == 0
    assert "SECRETTOKEN" not in caplog.text


def test_notify_failure_swallows_bad_context(monkeypatch):
    clear_env(monkeypatch)
    alerts.notify_failure({})  # must not raise


class FakeSMTP:
    instances = []

    def __init__(self, host, port, timeout=None):
        self.host, self.port, self.calls, self.sent = host, port, [], None
        FakeSMTP.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def starttls(self):
        self.calls.append("starttls")

    def login(self, user, password):
        self.calls.append(("login", user, password))

    def send_message(self, msg):
        self.sent = msg


def set_email_env(monkeypatch, **extra):
    monkeypatch.setenv("ALERT_EMAIL_TO", "me@example.com")
    monkeypatch.setenv("ALERT_SMTP_USER", "sender@example.com")
    monkeypatch.setenv("ALERT_SMTP_PASSWORD", "app-pass-123")
    for k, v in extra.items():
        monkeypatch.setenv(k, v)


def test_email_sent_with_starttls_and_subject(monkeypatch):
    clear_env(monkeypatch)
    set_email_env(monkeypatch)
    FakeSMTP.instances.clear()
    monkeypatch.setattr(alerts.smtplib, "SMTP", FakeSMTP)
    alerts.notify_failure(fake_context("price -1 invalid"))
    smtp = FakeSMTP.instances[0]
    assert (smtp.host, smtp.port) == ("smtp.gmail.com", 587)
    assert smtp.calls == ["starttls", ("login", "sender@example.com", "app-pass-123")]
    assert smtp.sent["To"] == "me@example.com"
    assert smtp.sent["From"] == "sender@example.com"
    assert "FAILED: market_prices_daily.validate" in smtp.sent["Subject"]
    assert "price -1 invalid" in smtp.sent.get_content()


def test_email_port_465_uses_ssl(monkeypatch):
    clear_env(monkeypatch)
    set_email_env(monkeypatch, ALERT_SMTP_PORT="465", ALERT_SMTP_HOST="smtp.example.com")
    FakeSMTP.instances.clear()
    monkeypatch.setattr(alerts.smtplib, "SMTP_SSL", FakeSMTP)
    assert alerts.send_alert("hi") == 1
    smtp = FakeSMTP.instances[0]
    assert (smtp.host, smtp.port) == ("smtp.example.com", 465)
    assert "starttls" not in smtp.calls


def test_email_not_configured_is_skipped(monkeypatch):
    clear_env(monkeypatch)
    monkeypatch.setenv("ALERT_EMAIL_TO", "me@example.com")  # missing user/password
    monkeypatch.setattr(alerts.smtplib, "SMTP", FakeSMTP)
    FakeSMTP.instances.clear()
    assert alerts.send_alert("hi") == 0
    assert FakeSMTP.instances == []


def test_email_failure_never_raises_and_does_not_leak_password(monkeypatch, caplog):
    clear_env(monkeypatch)
    set_email_env(monkeypatch)

    def boom(*a, **k):
        raise OSError("auth failed for app-pass-123")

    monkeypatch.setattr(alerts.smtplib, "SMTP", boom)
    assert alerts.send_alert("hi") == 0
    assert "app-pass-123" not in caplog.text
