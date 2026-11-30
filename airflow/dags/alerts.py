"""Failure alerts for Airflow tasks, configured entirely by environment variables (see .env.example).

Channels (use any combination; with none set, alerts are skipped and only logged):
  Email (SMTP):  ALERT_EMAIL_TO, ALERT_SMTP_USER, ALERT_SMTP_PASSWORD
                 optional: ALERT_SMTP_HOST (default smtp.gmail.com), ALERT_SMTP_PORT (default 587),
                           ALERT_EMAIL_FROM (default ALERT_SMTP_USER)
  Telegram:      ALERT_TELEGRAM_BOT_TOKEN + ALERT_TELEGRAM_CHAT_ID
  Slack:         ALERT_SLACK_WEBHOOK_URL
"""
from __future__ import annotations

import logging
import os
import smtplib
from email.message import EmailMessage

import requests

log = logging.getLogger(__name__)

TIMEOUT_SECONDS = 10
MAX_ERROR_CHARS = 500


def _send_email(text: str, subject: str = "[Market Tracker] Alert") -> bool:
    to_addr = os.environ.get("ALERT_EMAIL_TO", "").strip()
    user = os.environ.get("ALERT_SMTP_USER", "").strip()
    password = os.environ.get("ALERT_SMTP_PASSWORD", "").strip()
    if not (to_addr and user and password):
        return False
    host = os.environ.get("ALERT_SMTP_HOST", "").strip() or "smtp.gmail.com"
    port = int(os.environ.get("ALERT_SMTP_PORT", "").strip() or 587)
    from_addr = os.environ.get("ALERT_EMAIL_FROM", "").strip() or user

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = from_addr
    msg["To"] = to_addr
    msg.set_content(text)

    if port == 465:
        with smtplib.SMTP_SSL(host, port, timeout=TIMEOUT_SECONDS) as smtp:
            smtp.login(user, password)
            smtp.send_message(msg)
    else:
        with smtplib.SMTP(host, port, timeout=TIMEOUT_SECONDS) as smtp:
            smtp.starttls()
            smtp.login(user, password)
            smtp.send_message(msg)
    return True


def _send_telegram(text: str) -> bool:
    token = os.environ.get("ALERT_TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("ALERT_TELEGRAM_CHAT_ID", "").strip()
    if not (token and chat_id):
        return False
    resp = requests.post(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data={"chat_id": chat_id, "text": text, "disable_web_page_preview": "true"},
        timeout=TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    return True


def _send_slack(text: str) -> bool:
    url = os.environ.get("ALERT_SLACK_WEBHOOK_URL", "").strip()
    if not url:
        return False
    resp = requests.post(url, json={"text": text}, timeout=TIMEOUT_SECONDS)
    resp.raise_for_status()
    return True


def send_alert(text: str, subject: str = "[Market Tracker] Alert") -> int:
    """Send text to every configured channel. Never raises. Returns how many channels succeeded."""
    sent = 0
    channels = (
        ("email", lambda: _send_email(text, subject)),
        ("telegram", lambda: _send_telegram(text)),
        ("slack", lambda: _send_slack(text)),
    )
    for name, sender in channels:
        try:
            if sender():
                sent += 1
        except Exception as exc:  # noqa: BLE001
            # Log only the exception class: request errors can contain the URL (and the bot token).
            log.error("Alert via %s failed: %s", name, type(exc).__name__)
    if sent == 0:
        log.warning("No alert channel delivered the message. Is one configured in .env?")
    return sent


def build_message(context: dict) -> str:
    ti = context.get("task_instance") or context.get("ti")
    dag_id = getattr(ti, "dag_id", None) or getattr(context.get("dag"), "dag_id", "?")
    task_id = getattr(ti, "task_id", "?")
    run_id = context.get("run_id", "?")
    try_number = getattr(ti, "try_number", "?")
    error = str(context.get("exception") or "no exception details")
    if len(error) > MAX_ERROR_CHARS:
        error = error[:MAX_ERROR_CHARS] + "..."
    lines = [
        "🚨 Airflow task failed",
        f"DAG: {dag_id}",
        f"Task: {task_id}",
        f"Run: {run_id}",
        f"Attempt: {try_number}",
        f"Error: {error}",
    ]
    log_url = getattr(ti, "log_url", None)
    if log_url:
        lines.append(f"Logs: {log_url}")
    return "\n".join(lines)


def notify_failure(context: dict) -> None:
    """Airflow on_failure_callback. Fires once a task has failed for good (after its retries)."""
    try:
        ti = context.get("task_instance") or context.get("ti")
        subject = f"[Market Tracker] FAILED: {getattr(ti, 'dag_id', '?')}.{getattr(ti, 'task_id', '?')}"
        send_alert(build_message(context), subject)
    except Exception as exc:  # noqa: BLE001
        log.error("Could not build failure alert: %s", type(exc).__name__)
