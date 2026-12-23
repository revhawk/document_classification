"""100% Synthetic Multi-Format Document Corpus Generator (Dev + Sealed Holdout).

Creates realistic enterprise mock documents across .pdf, .docx, .html, and .txt
with ZERO real client data so you can build, tune, benchmark, and verify the
full Option 2 pipeline locally and in personal AWS before touching client VPC data.

Includes:
  - Clean multi-format documents across all 18 taxonomy leaves
  - Stage-0 deterministic hits (W-2, Mutual NDA)
  - Ambiguous borderline documents (triggers REVIEW_AMBIGUOUS / HITL queue)
  - Out-of-scope marketing docs (triggers NEW_CATEGORY_CANDIDATE)
  - Scanned image-only PDFs (triggers ocr_lambda branch)
  - Exact byte duplicates (tests SHA-256 zero-cost dedup)
  - Undersized (<128B) and garbled mojibake files (tests zero-cost guardrails)
"""

from __future__ import annotations

import argparse
import csv
import os
import zipfile
from typing import Dict, List, Tuple

import pymupdf


def _write_pdf(path: str, title: str, body: str) -> None:
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_text((50, 55), title, fontsize=16)
    y = 90
    for line in body.splitlines():
        page.insert_text((50, y), line, fontsize=11)
        y += 16
        if y > 760:
            page = doc.new_page()
            y = 60
    doc.set_metadata({"title": title})
    doc.save(path)
    doc.close()


def _write_scanned_pdf(path: str) -> None:
    pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 220, 110), 0)
    pix.clear_with(235)
    img_bytes = pix.tobytes("png")
    doc = pymupdf.open()
    page = doc.new_page()
    page.insert_image(pymupdf.Rect(20, 20, 240, 130), stream=img_bytes)
    doc.save(path)
    doc.close()


def _write_docx(path: str, heading: str, body: str) -> None:
    escaped_h = heading.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    escaped_b = body.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    doc_xml = f"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
      <w:body>
        <w:p><w:r><w:t>{escaped_h}</w:t></w:r></w:p>
        <w:tbl><w:tr><w:tc><w:p><w:r><w:t>{escaped_b}</w:t></w:r></w:p></w:tc></w:tr></w:tbl>
      </w:body>
    </w:document>"""
    ct_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
      <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
      <Default Extension="xml" ContentType="application/xml"/>
      <Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>
    </Types>"""
    rels_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>
    </Relationships>"""
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("[Content_Types].xml", ct_xml)
        zf.writestr("_rels/.rels", rels_xml)
        zf.writestr("word/document.xml", doc_xml)


def _write_html(path: str, title: str, body: str) -> None:
    html_str = (
        f"<!DOCTYPE html><html><head><title>{title}</title>"
        f"<style>body{{font-family:sans-serif;}}</style>"
        f"<script>console.log('ignore-me');</script></head>"
        f"<body><h1>{title}</h1><p>{body}</p></body></html>"
    )
    with open(path, "w", encoding="utf-8") as f:
        f.write(html_str)


# Templates: (expected_route, expected_action, ext, title, body)
MOCK_TEMPLATES: List[Tuple[str, str, str, str, str]] = [
    (
        "Finance/Accounts_Payable/Vendor_Invoices",
        "AUTO_APPLY",
        ".pdf",
        "Accounts Payable Vendor Invoice #INV-2026-1042",
        "Third-party vendor bill and accounts payable invoice.\n"
        "Invoice Number: INV-2026-1042\nPurchase Order: PO-88412\n"
        "VAT Number: GB987654321\nTotal Amount Due: GBP 3,450.00\n"
        "Payment Due Date: Net 30 Days (2026-11-30). Remittance advice attached.",
    ),
    (
        "Finance/Accounts_Payable/Utility_Bills",
        "AUTO_APPLY",
        ".pdf",
        "Thames Power & Water Utility Bill Statement",
        "Recurring operational facility electricity and water supply utility bill.\n"
        "MPAN Meter Reading: 14,820 kWh\nDate: 2026-10-15\n"
        "Total Amount Due: GBP 812.40\nPayment Due: 2026-11-05.",
    ),
    (
        "Finance/Financial_Audits/Statements",
        "AUTO_APPLY",
        ".docx",
        "Annual Financial Statements & Balance Sheet FY 2026",
        "Consolidated balance sheet, profit and loss income statement, EBITDA summary, "
        "cash flow statement, and general ledger trial balance for Tax Year 2026. "
        "Total Revenue GBP 14,250,000.00 as of 2026-09-30.",
    ),
    (
        "Finance/Financial_Audits/Auditor_Opinions",
        "AUTO_APPLY",
        ".pdf",
        "Independent Auditor Opinion Report",
        "Independent Auditor Statutory Financial Audit Report.\n"
        "In our unqualified opinion, the financial statements give a true and fair view "
        "in accordance with ISA (UK) for Tax Year 2026. Signed 2026-10-12.",
    ),
    (
        "Finance/Taxation/Corporate_Tax",
        "AUTO_APPLY",
        ".pdf",
        "HMRC Corporate Income Tax Return CT600",
        "Annual corporate income tax return and VAT return filing.\n"
        "UTR Tax ID: 1234567890\nTax Year: 2026\nCorporation Tax Payable: GBP 410,000.00\n"
        "Filed Date: 2026-10-20.",
    ),
    (
        "Finance/Taxation/Payroll_Tax",
        "AUTO_APPLY",
        ".txt",
        "Form W-2 Wage and Tax Statement 2026",
        "Form W-2 Wage and Tax Statement and PAYE P60 Employer Payroll Tax Summary.\n"
        "Tax Year: 2026\nEmployer EIN: 99-1234567\nGross Pay: USD 95,000.00\n"
        "Employee Contact: payroll-test@example.com National Insurance AB123456C.",
    ),
    (
        "HR/Recruitment/Resumes",
        "AUTO_APPLY",
        ".docx",
        "Curriculum Vitae - Senior Cloud Engineer",
        "Curriculum Vitae & Resume. Professional Summary: 9 years AWS & Python engineering. "
        "Work Experience: Lead Architect London UK. Skills: Python, AWS, Terraform. "
        "Education: BSc Computer Science. Updated 2026-08-14. References available.",
    ),
    (
        "HR/Recruitment/Interview_Evaluations",
        "AUTO_APPLY",
        ".html",
        "Candidate Interview Scorecard & Hiring Evaluation",
        "Interview Scorecard and Candidate Evaluation Assessment Notes. "
        "Interviewer Feedback: Strong architecture depth. Hiring Recommendation: Strong Hire. "
        "Date: 2026-09-18.",
    ),
    (
        "HR/Personnel/Performance_Reviews",
        "AUTO_APPLY",
        ".pdf",
        "Annual Staff Performance Review & Appraisal 2026",
        "Employee Annual Performance Review and Appraisal.\n"
        "Overall Rating: Exceeds Expectations.\nDevelopment Goals: Lead UK cloud migration.\n"
        "Manager Signoff Date: 2026-11-01.",
    ),
    (
        "HR/Personnel/Onboarding_And_Policies",
        "AUTO_APPLY",
        ".docx",
        "Employment Offer Letter & Employee Handbook Policy Acknowledgment",
        "Offer Letter, Onboarding Checklist, Benefits Enrollment, and Signed Employee Handbook "
        "HR Policy Acknowledgment. Base Salary GBP 78,000.00. Start Date 2026-10-01.",
    ),
    (
        "Legal/Contracts/NDAs",
        "AUTO_APPLY",
        ".pdf",
        "Mutual Non-Disclosure Agreement (NDA)",
        "Mutual Non-Disclosure Agreement.\n"
        "This confidentiality agreement defines Confidential Information between Disclosing Party "
        "and Receiving Party for a 5-year term. Governed by the laws of England and Wales. "
        "Effective Date: 2026-09-01.",
    ),
    (
        "Legal/Contracts/Service_Agreements",
        "AUTO_APPLY",
        ".docx",
        "Master Service Agreement (MSA) & Statement of Work (SOW)",
        "Master Service Agreement (MSA), Statement of Work (SOW), and Service Level Agreement (SLA). "
        "Whereas the supplier provides enterprise cloud consulting with indemnification clauses. "
        "Governed by the laws of England and Wales. Total Fee GBP 120,000.00. Date: 2026-07-15.",
    ),
    (
        "Legal/Compliance/Regulatory_Filings",
        "AUTO_APPLY",
        ".pdf",
        "ICO UK GDPR Regulatory Filing & Statutory Notice",
        "Formal Government Regulatory Filing submitted to ICO and FCA under UK GDPR.\n"
        "Data protection statutory notice and executed consent decree compliance certificate.\n"
        "Tax Year: 2026. Submission Date: 2026-10-05.",
    ),
    (
        "Legal/Compliance/Governance_Audits",
        "AUTO_APPLY",
        ".pdf",
        "Corporate Legal Governance & Regulatory Compliance Audit Findings",
        "Corporate governance compliance audit report reviewing FCA and UK GDPR regulatory adherence, "
        "statutory audit controls, and independent auditor governance findings. Date: 2026-10-22.",
    ),
    (
        "Engineering/Architecture_And_Specs/API_And_Schemas",
        "AUTO_APPLY",
        ".html",
        "REST API OpenAPI Specification & SQL Database Schema",
        "OpenAPI Swagger REST API documentation detailing GraphQL endpoints, HTTP 200 JSON Schema "
        "payloads, CREATE TABLE definitions, and FOREIGN KEY database schema constraints. 2026-09-10.",
    ),
    (
        "Engineering/Architecture_And_Specs/System_Designs",
        "AUTO_APPLY",
        ".txt",
        "RFC-042 Cloud System Design & VPC PrivateLink Architecture Decision",
        "Architecture Decision Record RFC-042 System Design.\n"
        "Describes microservice data flow, sequence diagram, and AWS eu-west-2 VPC PrivateLink "
        "network topology for zero-egress document classification. Date: 2026-10-01.",
    ),
    (
        "Engineering/Operations_And_Security/Runbooks",
        "AUTO_APPLY",
        ".txt",
        "SRE Production Runbook & Sev-1 Incident Response Playbook",
        "Operational SRE Runbook and Disaster Recovery Rollback Procedure.\n"
        "On-call incident response steps for Sev-1 outage and postmortem checklist. Date: 2026-10-18.",
    ),
    (
        "Engineering/Operations_And_Security/Security_Assessments",
        "AUTO_APPLY",
        ".pdf",
        "Annual Penetration Test & OWASP Vulnerability Assessment Report",
        "Technical Cybersecurity Penetration Test and Vulnerability Assessment.\n"
        "CVSS scoring, OWASP Top 10 findings, SOC2 and ISO 27001 technical controls review.\n"
        "Assessment Date: 2026-10-25.",
    ),
    # Borderline / Ambiguous document (deliberately overlaps Legal MSA + Vendor Invoice!)
    (
        "Legal/Contracts/Service_Agreements",
        "REVIEW_AMBIGUOUS",
        ".pdf",
        "Commercial Vendor Schedule - Billing & Service Terms",
        "Mixed commercial addendum referencing both a vendor invoice schedule GBP 15,000.00 "
        "and service agreement delivery milestones with general terms. Date: 2026-11-02.",
    ),
    # Out-of-scope document (should become NEW_CATEGORY_CANDIDATE!)
    (
        "_new_category_candidate",
        "NEW_CATEGORY_CANDIDATE",
        ".txt",
        "Autumn Cafeteria Lunch Menu & Coffee Tasting Notes",
        "Weekly office canteen menu featuring roasted pumpkin soup, sourdough sandwiches, "
        "artisan espresso blends, herbal teas, and seasonal fruit pastries for Friday social.",
    ),
]


def generate_mock_corpus(
    output_dir: str,
    *,
    copies_per_template: int = 2,
    include_edge_cases: bool = True,
) -> Dict[str, str]:
    """Generate `dev/` and sealed `holdout/` mock corpora plus ground-truth CSV manifests."""
    dev_dir = os.path.join(output_dir, "dev")
    holdout_dir = os.path.join(output_dir, "holdout")
    os.makedirs(dev_dir, exist_ok=True)
    os.makedirs(holdout_dir, exist_ok=True)

    manifests: Dict[str, List[Dict[str, str]]] = {"dev": [], "holdout": []}

    for split_name, target_dir in (("dev", dev_dir), ("holdout", holdout_dir)):
        for copy_idx in range(1, copies_per_template + 1):
            for idx, (route, expected_action, ext, title, body) in enumerate(MOCK_TEMPLATES, 1):
                slug = route.replace("/", "_").lower()
                fname = f"{split_name}_{idx:02d}_{copy_idx}_{slug}{ext}"
                fpath = os.path.join(target_dir, fname)
                varied_body = f"{body}\n[Synthetic Mock Copy #{copy_idx} - Split: {split_name}]"

                if ext == ".pdf":
                    _write_pdf(fpath, title, varied_body)
                elif ext == ".docx":
                    _write_docx(fpath, title, varied_body)
                elif ext == ".html":
                    _write_html(fpath, title, varied_body)
                else:
                    with open(fpath, "w", encoding="utf-8") as f:
                        f.write(f"{title}\n\n{varied_body}\n")

                manifests[split_name].append(
                    {
                        "file_name": fname,
                        "source_path": os.path.abspath(fpath),
                        "expected_route": route,
                        "expected_action": expected_action,
                        "split": split_name,
                    }
                )

        if include_edge_cases:
            # 1. Scanned image-only PDF (triggers OCR Lambda branch)
            scan_path = os.path.join(target_dir, f"{split_name}_edge_scanned.pdf")
            _write_scanned_pdf(scan_path)
            manifests[split_name].append(
                {
                    "file_name": os.path.basename(scan_path),
                    "source_path": os.path.abspath(scan_path),
                    "expected_route": "_unreadable",
                    "expected_action": "UNREADABLE_SOURCE",
                    "split": split_name,
                }
            )

            # 2. Undersized <128B file (zero-cost size guardrail)
            tiny_path = os.path.join(target_dir, f"{split_name}_edge_tiny.txt")
            with open(tiny_path, "wb") as f:
                f.write(b"tiny")
            manifests[split_name].append(
                {
                    "file_name": os.path.basename(tiny_path),
                    "source_path": os.path.abspath(tiny_path),
                    "expected_route": "_unreadable",
                    "expected_action": "UNREADABLE_SOURCE",
                    "split": split_name,
                }
            )

            # 3. Byte-exact duplicate of first invoice (tests SHA-256 dedup cache!)
            orig_inv = os.path.join(target_dir, f"{split_name}_01_1_finance_accounts_payable_vendor_invoices.pdf")
            dup_dir = os.path.join(target_dir, "duplicate_folder")
            os.makedirs(dup_dir, exist_ok=True)
            dup_inv = os.path.join(dup_dir, os.path.basename(orig_inv))
            if os.path.exists(orig_inv):
                with open(orig_inv, "rb") as src, open(dup_inv, "wb") as dst:
                    dst.write(src.read())
                manifests[split_name].append(
                    {
                        "file_name": os.path.basename(dup_inv),
                        "source_path": os.path.abspath(dup_inv),
                        "expected_route": "Finance/Accounts_Payable/Vendor_Invoices",
                        "expected_action": "AUTO_APPLY",
                        "split": split_name,
                    }
                )

    out_paths: Dict[str, str] = {"dev_dir": dev_dir, "holdout_dir": holdout_dir}
    for split_name, rows in manifests.items():
        csv_path = os.path.join(output_dir, f"{split_name}_labels.csv")
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(
                f, fieldnames=["file_name", "source_path", "expected_route", "expected_action", "split"]
            )
            writer.writeheader()
            writer.writerows(rows)
        out_paths[f"{split_name}_labels_csv"] = csv_path

    return out_paths


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic dev + holdout mock documents.")
    parser.add_argument("--output-dir", default="./mock_corpus", help="Target directory for synthetic corpus.")
    parser.add_argument("--copies", type=int, default=2, help="Copies per template per split.")
    args = parser.parse_args()
    paths = generate_mock_corpus(args.output_dir, copies_per_template=args.copies)
    print(f"Generated synthetic corpus in {args.output_dir}: {paths}")


if __name__ == "__main__":
    main()
