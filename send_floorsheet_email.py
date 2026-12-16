#!/usr/bin/env python3

import os
import smtplib
import sys
from datetime import date
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path


DEFAULT_RECIPIENT = "sanishtamang@kit.edu.np"


def fail(message: str) -> int:
    print(f"[ERROR] {message}", flush=True)
    return 1


def send_email(csv_path: Path) -> int:
    smtp_host = os.getenv("SMTP_HOST") or "smtp.gmail.com"
    smtp_port_value = os.getenv("SMTP_PORT") or "587"
    try:
        smtp_port = int(smtp_port_value)
    except (TypeError, ValueError):
        return fail("SMTP_PORT must be a numeric port.")
    smtp_username = os.getenv("SMTP_USERNAME")
    smtp_password = os.getenv("SMTP_PASSWORD")
    mail_from = os.getenv("MAIL_FROM", smtp_username)
    mail_to = os.getenv("MAIL_TO", DEFAULT_RECIPIENT)

    if not smtp_username:
        return fail("SMTP_USERNAME is not configured.")
    if not smtp_password:
        return fail("SMTP_PASSWORD is not configured.")
    if not mail_from:
        return fail("MAIL_FROM is not configured.")

    business_date = csv_path.stem.removeprefix("floorsheet_")
    subject = f"Daily NEPSE Floorsheet - {business_date}"

    message = MIMEMultipart()
    message["From"] = mail_from
    message["To"] = mail_to
    message["Subject"] = subject
    message.attach(
        MIMEText(
            f"Attached is the NEPSE floorsheet for {business_date}.",
            "plain",
            "utf-8",
        )
    )
    with csv_path.open("rb") as attachment:
        part = MIMEApplication(attachment.read(), Name=csv_path.name)
    part["Content-Disposition"] = f'attachment; filename="{csv_path.name}"'
    message.attach(part)

    try:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=30) as smtp:
            smtp.ehlo()
            smtp.starttls()
            smtp.ehlo()
            smtp.login(smtp_username, smtp_password)
            smtp.send_message(message, from_addr=mail_from, to_addrs=[mail_to])
    except (smtplib.SMTPException, OSError) as exc:
        return fail(f"Could not send floorsheet email: {exc}")

    print(f"[OK] Sent {csv_path.name} to {mail_to}", flush=True)
    return 0


def main() -> int:
    today = date.today().isoformat()
    csv_path = Path(f"floorsheet_{today}.csv")

    if not csv_path.is_file():
        return fail(f"Today's floorsheet CSV was not generated: {csv_path}")

    return send_email(csv_path)


if __name__ == "__main__":
    sys.exit(main())
