"""Tier 5: Security & Guardrail Mutation Test Runner (Zero External Dependencies).

Mirrors AWS_chatbot_experiment/tests/mutation_test.py: copies source code into an
isolated temp directory, injects targeted security & business-logic mutations into
critical guardrails (`locality.py`, `entity_extractor.py`, `sidecar.py`, `ledger.py`),
and verifies our unit/contract tests KILL 100% of mutants.

Exits 0 iff all mutants are killed; exits 1 if any mutant survives.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from typing import List

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


@dataclass(frozen=True)
class Mutant:
    name: str
    rel_file: str
    target: str
    replacement: str
    test_target: str


MUTANTS: List[Mutant] = [
    Mutant(
        name="M1_allow_us_east_1_region",
        rel_file="document_classification/core/locality.py",
        target='ALLOWED_AWS_REGIONS: frozenset[str] = frozenset({"eu-west-2", "eu-west-1"})',
        replacement='ALLOWED_AWS_REGIONS: frozenset[str] = frozenset({"eu-west-2", "eu-west-1", "us-east-1"})',
        test_target="tests/unit/test_unit_core.py -k test_locality_blocks_non_uk_ireland_regions",
    ),
    Mutant(
        name="M2_allow_eu_cross_region_prefix",
        rel_file="document_classification/core/locality.py",
        target='    "eu.",\n',
        replacement='    # mutated: eu. removed\n',
        test_target="tests/unit/test_unit_core.py -k test_locality_blocks_cross_region_bedrock_profiles_and_arns",
    ),
    Mutant(
        name="M3_allow_cross_region_vpc_endpoint",
        rel_file="document_classification/core/locality.py",
        target="if found_region != validated_region:",
        replacement="if False and found_region != validated_region:",
        test_target="tests/unit/test_unit_core.py -k test_locality_blocks_external_saas_and_foreign_aws_endpoints",
    ),
    Mutant(
        name="M4_ignore_env_region_drift",
        rel_file="document_classification/core/locality.py",
        target="if env_region != pinned:",
        replacement="if False and env_region != pinned:",
        test_target="tests/unit/test_unit_core.py -k test_locality_blocks_runtime_env_and_ocr_region_drift",
    ),
    Mutant(
        name="M5_allow_inference_profile_only_bedrock_model",
        rel_file="document_classification/core/locality.py",
        target='if "ON_DEMAND" not in inference_types:',
        replacement='if False and "ON_DEMAND" not in inference_types:',
        test_target="tests/unit/test_unit_core.py -k test_verify_bedrock_model_in_region_on_demand_vs_inference_profile",
    ),
    Mutant(
        name="M6_disable_pii_redaction_in_sidecars",
        rel_file="document_classification/storage/sidecar.py",
        target='masked = pattern.sub(f"[{label}]", masked)',
        replacement="masked = masked  # mutated: no PII redaction",
        test_target="tests/unit/test_unit_core.py -k test_sidecar_determinism_compression_pii_redaction_and_restart",
    ),
    Mutant(
        name="M7_ignore_sha256_mismatch_on_restart",
        rel_file="document_classification/storage/sidecar.py",
        target='if existing.get("content_sha256") != content_sha256:',
        replacement='if False and existing.get("content_sha256") != content_sha256:',
        test_target="tests/unit/test_unit_core.py -k test_sidecar_determinism_compression_pii_redaction_and_restart",
    ),
    Mutant(
        name="M8_disable_entity_confidence_weighting",
        rel_file="document_classification/ingestion/entity_extractor.py",
        target="return round((1.0 - w) * mc + w * es, 4)",
        replacement="return round(mc, 4)",
        test_target="tests/unit/test_unit_core.py -k test_structured_entity_extraction_and_weighted_confidence",
    ),
]


def _copy_project(dst: str) -> None:
    ignore = shutil.ignore_patterns(
        ".git",
        "__pycache__",
        ".pytest_cache",
        "mock_corpus",
        "output",
        "sample_docs",
        "logs",
        "*.db*",
        "*.xlsx",
        "*.csv",
    )
    shutil.copytree(ROOT_DIR, dst, ignore=ignore, dirs_exist_ok=True)


def run_mutations() -> int:
    killed = 0
    survived: List[str] = []

    print(f"=== Running {len(MUTANTS)} Security & Guardrail Mutation Tests ===")
    for mutant in MUTANTS:
        with tempfile.TemporaryDirectory(prefix="mutant_") as tmp_dir:
            _copy_project(tmp_dir)
            file_path = os.path.join(tmp_dir, mutant.rel_file)
            with open(file_path, "r", encoding="utf-8") as f:
                src = f.read()
            if mutant.target not in src:
                print(f"[ERROR] Target snippet not found for {mutant.name} in {mutant.rel_file}")
                survived.append(mutant.name)
                continue

            mutated = src.replace(mutant.target, mutant.replacement, 1)
            with open(file_path, "w", encoding="utf-8") as f:
                f.write(mutated)

            cmd = [sys.executable, "-m", "pytest", "-q", *mutant.test_target.split()]
            proc = subprocess.run(cmd, cwd=tmp_dir, capture_output=True, text=True)
            if proc.returncode != 0:
                killed += 1
                print(f"  [KILLED]   {mutant.name}")
            else:
                survived.append(mutant.name)
                print(f"  [SURVIVED] {mutant.name} (tests passed despite broken guardrail!)")

    score = (killed / len(MUTANTS)) * 100.0 if MUTANTS else 100.0
    print(f"\nMutation Score: {killed}/{len(MUTANTS)} ({score:.1f}%) killed.")
    if survived:
        print(f"FAILED: Surviving mutants: {survived}")
        return 1
    print("PASSED: 100% of security & guardrail mutants killed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(run_mutations())
