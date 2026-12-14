#!/usr/bin/env python3
"""
Email the latest morning report PDF.

Cowork writes:  <DATA_ROOT>/market_watch/processed/morning_report/{TIMESTAMP}_report.pdf
This script:    finds the latest one and emails it — only if it was written in the
                last --max-age-hours (default 6), so a failed day never resends an old report,
                and only once: the sent file's name is kept in .last_sent beside the PDFs, so
                running it twice (a second try for slow days) never emails the same report twice.

Usage:
  python jobs/send_report.py                          # auto-find latest PDF
  python jobs/send_report.py --pdf /path/to/file.pdf  # explicit path
  python jobs/send_report.py --subject "My Report"    # custom subject
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.env import load_env
load_env()  # must run before constant.py is imported (it reads env vars at import time)

from src.utility.constant import MORNING_REPORT_DIR


def find_latest_pdf(folder: Path) -> Path | None:
    pdfs = sorted(folder.glob("*_report.pdf"))
    return pdfs[-1] if pdfs else None


def main():
    parser = argparse.ArgumentParser(description="Email the latest morning report PDF")
    parser.add_argument("--pdf", type=str, default=None,
                        help="Explicit PDF path (default: latest in data/morning_report/)")
    parser.add_argument("--subject", type=str, default=None,
                        help="Email subject override")
    parser.add_argument("--max-age-hours", type=float, default=6,
                        help="Skip sending if the newest PDF is older than this (0 = no check)")
    args = parser.parse_args()

    today = date.today().isoformat()

    if args.pdf:
        pdf_path = Path(args.pdf)
    else:
        report_dir = Path(MORNING_REPORT_DIR)
        pdf_path = find_latest_pdf(report_dir)
        if pdf_path is None:
            print(f"[send-report] no PDFs found in {report_dir}")
            sys.exit(1)

    if not pdf_path.exists():
        print(f"[send-report] PDF not found: {pdf_path}")
        sys.exit(1)

    age_h = (time.time() - pdf_path.stat().st_mtime) / 3600
    if not args.pdf and args.max_age_hours and age_h > args.max_age_hours:
        print(f"[send-report] newest PDF {pdf_path.name} is {age_h:.1f}h old (> {args.max_age_hours}h) — "
              "today's report was not generated; not sending")
        sys.exit(2)

    sent_marker = pdf_path.parent / ".last_sent"
    if not args.pdf and sent_marker.exists() and sent_marker.read_text(encoding="utf-8").strip() == pdf_path.name:
        print(f"[send-report] {pdf_path.name} was already sent; nothing to do")
        return

    print(f"[send-report] sending: {pdf_path.name}")

    from src.utility.emailer import send_report
    payload = {
        "subject": args.subject or f"Premarket Report from Jason — {today}",
        "body": f"Premarket report for {today}. See attached PDF.",
        "attachments": [str(pdf_path)],
    }
    send_report(payload)
    if not args.pdf:
        sent_marker.write_text(pdf_path.name, encoding="utf-8")
    print("[send-report] done")


if __name__ == "__main__":
    main()
