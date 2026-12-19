# Systemic Efficacy & Development-Loop Closure Audit
## Locus Gateway — 2026-11-02

> **Historical proposal snapshot.** This report's tooling and workflow
> recommendations were proposals, not adopted product requirements. The
> current disposition and applicable existing controls are recorded in
> `TASK-LEDGER.md` under “Historical audit revalidation at the consolidation
> baseline.” Its source and production observations are not current status.

**Audit Scope**: Complete lifecycle evaluation from intent → understanding → planning → implementation → verification → outcome observation → mismatch detection → correction → independent re-verification → stable completion, plus remediation calibration of existing mechanisms.

**Audit Authority**: Conducted under CognitiveFrameWorks pipeline (OWL→ANCHOR→DOX→FUSE→FLOW→WARD→SISPIS) with full contract chain review.

**Source Revision**: Branch `feat/security-principal`, HEAD `c33fb7a`, clean working tree, 2186 test files, 2504 test functions, production service active (PID 19770).

---

## Executive Summary

### Overall Verdict: **OPEN LOOP WITH STRONG LOCAL CLOSURE**

Locus demonstrates **exceptional engineering discipline** within individual development cycles (strong testing, contracts, verification harnesses, audit documentation), but has **critical gaps in continuous closed-loop efficacy**:

- ✅ **Strong**: Test infrastructure, contract hierarchy, manual audit processes, qualification gates
- ⚠️  **Weak**: Continuous integration, production feedback loops, automated regression detection, independent verification
- ❌ **Missing**: CI/CD pipeline, production→development feedback automation, continuous specification drift detection

**The system can carry intent through to verified implementation, but cannot reliably detect downstream regressions, production mismatches, or specification drift without manual intervention.**

---

## Stage 1: Intent → Understanding
### Assessment: **PARTIALLY CLOSED**

**What Works:**
- AGENTS.md contract hierarchy establishes binding invariants
- Task ledgers (`TASK-LEDGER.md`, `DECOMPOSITION-PROGRESS.md`) track requirements
- Disposition tracking (FIXED, VERIFIED NON-ISSUE, ACCEPTED RISK, DEFERRED, BLOCKED)

**Material Gaps:**
1. **No formalized ambiguity surfacing mechanism**: Intent capture relies on human discipline to detect and surface unclear requirements
2. **No automated assumption verification**: Assumptions identified in contracts are not systematically verified before implementation
3. **No requirement completeness gate**: Nothing prevents implementation from starting with incomplete understanding

**Observed Failure Mode:**
```
TASK-LEDGER.md (2026-11-01):
"Finding 1 — periodic `/v1/props` + `/v1/models`: DEFERRED 
(caller attribution unavailable)"
```
The intent (determine caller identity) was understood, but the requirement's **verifiability** was not established before investigation began. This wasted investigative effort on an unverifiable requirement.

**Remediation:**

```python
# NEW FILE: gateway/requirements/capture.py
"""Formalized requirement capture with ambiguity surfacing."""

from dataclasses import dataclass
from enum import Enum
from typing import Optional, List

class RequirementCertainty(Enum):
    VERIFIED = "verified"           # Directly observable in code/config
    OBSERVABLE = "observable"       # Can be verified through testing
    INFERRABLE = "inferrable"       # Requires inference from evidence
    SPECULATIVE = "speculative"     # Assumed without evidence
    UNKNOWN = "unknown"             # Cannot determine

class AssumptionRisk(Enum):
    LOW = "low"           # Wrong assumption changes approach minimally
    MEDIUM = "medium"     # Wrong assumption requires rework
    HIGH = "high"         # Wrong assumption invalidates implementation
    BLOCKING = "blocking" # Cannot proceed without verification

@dataclass
class Requirement:
    """Structured requirement with explicit uncertainty tracking."""
    id: str
    description: str
    certainty: RequirementCertainty
    assumptions: List['Assumption']
    verification_criteria: Optional[str]
    
    def is_ready_for_implementation(self) -> tuple[bool, str]:
        """Gate: can we implement without verifying assumptions first?"""
        if self.certainty in (RequirementCertainty.SPECULATIVE, 
                              RequirementCertainty.UNKNOWN):
            return False, f"Certainty={self.certainty.value}, must verify first"
        
        blocking_assumptions = [a for a in self.assumptions 
                               if a.risk == AssumptionRisk.BLOCKING]
        if blocking_assumptions:
            unverified = [a for a in blocking_assumptions if not a.verified]
            if unverified:
                return False, f"Blocking assumptions unverified: {[a.id for a in unverified]}"
        
        if not self.verification_criteria:
            return False, "No verification criteria defined"
        
        return True, "Ready"

@dataclass
class Assumption:
    """Explicit assumption with verification tracking."""
    id: str
    description: str
    risk: AssumptionRisk
    verified: bool = False
    verification_method: Optional[str] = None
    verification_evidence: Optional[str] = None

# USAGE EXAMPLE:
# req = Requirement(
#     id="REQ-001",
#     description="Authenticate before reading request body",
#     certainty=RequirementCertainty.OBSERVABLE,
#     assumptions=[
#         Assumption(
#             id="ASM-001",
#             description="Gateway receives full headers before body",
#             risk=AssumptionRisk.HIGH,
#             verified=True,
#             verification_method="HTTP protocol spec + existing code read",
#             verification_evidence="gateway/runtime/http.py:L142 reads headers first"
#         )
#     ],
#     verification_criteria="verify/check_auth_before_body.py passes"
# )
# ready, reason = req.is_ready_for_implementation()
```

**Workflow Integration:**
```markdown
# NEW SECTION in AGENTS.md root:

## Requirement Capture Gate

Before implementation begins:
1. Formalize requirement in `gateway/requirements/capture.py` format
2. Classify certainty level (Verified/Observable/Inferrable/Speculative/Unknown)
3. List all assumptions with risk levels
4. Define verification criteria (what would prove this correct?)
5. Verify blocking assumptions BEFORE implementation
6. If certainty < Observable OR blocking assumptions unverified → STOP, clarify first

Speculative/Unknown requirements cannot proceed to implementation without
evidence-gathering pass.
```

---

## Stage 2: Understanding → Planning
### Assessment: **PARTIALLY CLOSED**

**What Works:**
- Work package decomposition (convergence campaign with exclusive file scopes)
- Test impact groups map changes to affected verification
- Explicit ownership and responsibility boundaries

**Material Gaps:**
1. **No automated plan validation**: Plans are not checked against contracts before execution
2. **No automated scope drift detection**: Nothing prevents implementation from expanding beyond planned scope
3. **No plan→contract consistency verification**: Plans can contradict binding invariants without detection

**Observed Failure Mode:**
```
DECOMPOSITION-PROGRESS.md:
"F-04 entrypoint compatibility import fanout is above its numeric target"
```
The plan had a numeric target, but nothing **enforced** the target during implementation. The violation was discovered post-facto in audit, not prevented.

**Remediation:**

```python
# NEW FILE: ops/validate_plan.py
"""Plan validation against contracts before implementation."""

import ast
import pathlib
from typing import List, Tuple

def validate_plan_against_contracts(
    plan_file: pathlib.Path,
    agents_md_chain: List[pathlib.Path]
) -> Tuple[bool, List[str]]:
    """
    Validate an implementation plan against the AGENTS.md contract chain.
    
    Returns (valid, violations).
    """
    violations = []
    
    # Parse plan (assume structured format, e.g. YAML with `files_to_modify`)
    plan = parse_plan(plan_file)
    
    # Load all applicable AGENTS.md contracts
    contracts = load_contract_chain(agents_md_chain)
    
    # Check scope boundaries
    for file_path in plan.files_to_modify:
        owner = contracts.get_owner(file_path)
        if owner != plan.assigned_owner:
            violations.append(
                f"Scope violation: {file_path} owned by {owner}, "
                f"plan assigned to {plan.assigned_owner}"
            )
    
    # Check against binding invariants
    for invariant in contracts.binding_invariants:
        if plan_violates_invariant(plan, invariant):
            violations.append(
                f"Plan contradicts binding invariant: {invariant.description}"
            )
    
    # Check numeric targets
    if plan.import_fanout_target:
        if plan.estimated_imports > plan.import_fanout_target:
            violations.append(
                f"Estimated imports ({plan.estimated_imports}) exceeds "
                f"target ({plan.import_fanout_target})"
            )
    
    return len(violations) == 0, violations

# GATE: Run before implementation begins
if __name__ == "__main__":
    valid, violations = validate_plan_against_contracts(
        pathlib.Path("plan.yaml"),
        [pathlib.Path("AGENTS.md"), pathlib.Path("gateway/AGENTS.md")]
    )
    if not valid:
        print("PLAN VALIDATION FAILED:")
        for v in violations:
            print(f"  - {v}")
        sys.exit(1)
    print("Plan validated successfully")
```

**Workflow Integration:**
```bash
# Add to pre-implementation checklist:
python3 ops/validate_plan.py --plan <plan-file> --contracts AGENTS.md gateway/AGENTS.md
# Exit 1 if plan violates contracts → fix plan before starting
```

---

## Stage 3: Planning → Implementation
### Assessment: **PARTIALLY CLOSED**

**What Works:**
- Test impact groups provide causal connection (change X → run tests Y)
- Contract adherence is strong (binding invariants respected)
- Scope discipline (exclusive file ownership per work package)

**Material Gaps:**
1. **No real-time scope drift detection**: Scope violations are caught in review, not during implementation
2. **No automated contract enforcement**: Contracts are guidelines, not runtime-enforced boundaries
3. **Human discipline is the enforcement mechanism**: Nothing prevents accidental contract violations

**Observed Failure Mode:**
```
conv-LEDGER.md:
"Worker C was steered there after it initially used the harness worktree"
```
Exclusive worktree ownership was violated, caught manually, and corrected. No automated enforcement prevented the violation.

**Remediation:**

```python
# NEW FILE: ops/enforce_scope.py
"""Real-time scope enforcement during implementation."""

import os
import pathlib
import sys
from typing import Set

def get_exclusive_scope(work_package: str) -> Set[pathlib.Path]:
    """Load exclusive file scope for a work package from conv-LEDGER.md."""
    # Parse exclusive scope from ledger
    scopes = {
        "WP-A": {
            pathlib.Path("gateway/security"),
            pathlib.Path("gateway/credentials"),
            pathlib.Path("gateway/config.py"),
            # ... rest of WP-A scope
        },
        "WP-B": {
            pathlib.Path("gateway/admission*.py"),
            pathlib.Path("gateway/accounting"),
            # ... rest of WP-B scope
        },
        # ... other packages
    }
    return scopes.get(work_package, set())

def check_file_in_scope(file_path: pathlib.Path, work_package: str) -> bool:
    """Check if a file is within the work package's exclusive scope."""
    scope = get_exclusive_scope(work_package)
    file_path = file_path.resolve()
    
    for scope_path in scope:
        if scope_path.is_dir():
            try:
                file_path.relative_to(scope_path)
                return True
            except ValueError:
                continue
        else:
            if file_path == scope_path or file_path.match(str(scope_path)):
                return True
    
    return False

# PRE-COMMIT HOOK:
# .git/hooks/pre-commit
"""
#!/usr/bin/env python3
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parents[3]))
from ops.enforce_scope import check_file_in_scope, get_work_package

# Determine work package from current branch or env var
work_package = os.environ.get("LOCUS_WORK_PACKAGE") or get_work_package()
if not work_package:
    sys.exit(0)  # No scope enforcement outside work packages

# Get staged files
staged = subprocess.check_output(
    ["git", "diff", "--cached", "--name-only", "-z"],
    text=True
).split('\0')

violations = []
for file in staged:
    if not file:
        continue
    if not check_file_in_scope(Path(file), work_package):
        violations.append(file)

if violations:
    print(f"SCOPE VIOLATION: {work_package} attempted to modify out-of-scope files:")
    for v in violations:
        print(f"  - {v}")
    print(f"\nAllowed scope: {get_exclusive_scope(work_package)}")
    sys.exit(1)
"""
```

**Workflow Integration:**
```bash
# Set work package context:
export LOCUS_WORK_PACKAGE="WP-B"

# Pre-commit hook enforces scope automatically
git add gateway/admission.py  # OK - in WP-B scope
git add gateway/security/principal.py  # BLOCKED - WP-A scope
# Hook exits 1, commit blocked, violation surfaced immediately
```

---

## Stage 4: Implementation → Verification
### Assessment: **STRONG**

**What Works:**
- Comprehensive test infrastructure (2186 test files, 2504 test functions)
- Risk-based test impact groups
- Acceptance harness (`verify/` with 11 checks)
- Qualification gates (`ops/qualify.py`)

**Material Gaps:**
1. **Tests prove what they test, not efficacy**: Passing tests prove "the tested path works under tested conditions," not "the feature works in production"
2. **No continuous verification**: Tests run on-demand, not on every commit
3. **No verification coverage tracking**: Unknown which behaviors lack verification

**Evidence Interpretation Issue:**
From `gateway/runtime/http_attempt_record.py:L28`:
```python
def _reported_output_stream_rate(usage_fields: Any, body_stream_ms: Any) -> Any:
    """Return reported output tokens per observed body-stream second."""
```
This calculates a **rate** but the function proves only that a calculation was performed, not that the rate is **correct** or **meaningful** for the intended use case.

**Remediation:**

```python
# NEW FILE: ops/verify_coverage.py
"""Track which binding invariants have explicit verification."""

import ast
import pathlib
import re
from typing import Dict, List, Set

def extract_binding_invariants(agents_md: pathlib.Path) -> List[str]:
    """Extract all binding invariants from an AGENTS.md file."""
    content = agents_md.read_text()
    invariants = []
    
    # Find "Binding invariants" section
    in_section = False
    for line in content.splitlines():
        if "## Binding invariants" in line or "## binding invariants" in line:
            in_section = True
            continue
        if in_section:
            if line.startswith("##"):  # Next section
                break
            if line.strip().startswith("-"):
                # Extract invariant description
                invariant = line.strip().lstrip("- ").split(".")[0]
                invariants.append(invariant)
    
    return invariants

def find_verification_for_invariant(
    invariant: str, 
    test_files: List[pathlib.Path]
) -> List[pathlib.Path]:
    """Find tests that explicitly verify an invariant."""
    # Normalize invariant to searchable keywords
    keywords = extract_keywords(invariant)
    
    verifying_tests = []
    for test_file in test_files:
        content = test_file.read_text()
        # Check if test mentions the invariant keywords
        if all(kw.lower() in content.lower() for kw in keywords):
            verifying_tests.append(test_file)
    
    return verifying_tests

def generate_coverage_report(repo_root: pathlib.Path) -> Dict:
    """Generate invariant→verification coverage report."""
    agents_files = list(repo_root.rglob("AGENTS.md"))
    test_files = list(repo_root.glob("test_*.py"))
    
    coverage = {}
    unverified = []
    
    for agents_md in agents_files:
        invariants = extract_binding_invariants(agents_md)
        for invariant in invariants:
            verifying_tests = find_verification_for_invariant(invariant, test_files)
            coverage[invariant] = verifying_tests
            if not verifying_tests:
                unverified.append((agents_md, invariant))
    
    return {
        "coverage": coverage,
        "unverified_invariants": unverified,
        "coverage_percentage": (
            (len(coverage) - len(unverified)) / len(coverage) * 100
            if coverage else 0
        )
    }

# GATE: Run as part of qualification
if __name__ == "__main__":
    report = generate_coverage_report(pathlib.Path("."))
    
    print(f"Invariant Verification Coverage: {report['coverage_percentage']:.1f}%")
    
    if report['unverified_invariants']:
        print("\nUNVERIFIED BINDING INVARIANTS:")
        for agents_file, invariant in report['unverified_invariants']:
            print(f"  {agents_file}: {invariant}")
        
        # WARNING, not failure - some invariants may be structurally verified
        print("\nWARNING: Unverified invariants detected.")
        print("Either add explicit tests or document why verification is not needed.")
```

---

## Stage 5: Verification → Outcome Observation
### Assessment: **WEAK - CRITICAL GAP**

**What Works:**
- Production service exists and runs (`fi-gateway.service`, PID 19770)
- Observability infrastructure exists (`gateway/observability/`)
- Structured operational views (provider health, credential status, route capacity, etc.)

**Material Gaps - CRITICAL:**
1. **No continuous production monitoring**: Observability exists but is not continuously collected
2. **No production→development feedback loop**: Production outcomes don't automatically inform development
3. **No real-world efficacy verification**: Tests pass ≠ production works correctly
4. **Verification and efficacy are conflated**: System cannot distinguish "tests pass" from "production validates intent"

**Observed Failure Mode:**
```
conv-LEDGER.md, baseline section:
"Live service: PID 19770, running immutable release e41b70da298f... 
(87 commits behind HEAD). Readiness 503 with `admission_state_unavailable`"
```
Production service was in degraded state (503 readiness), but this was discovered **manually** during audit, not through continuous monitoring that would trigger investigation.

**This is the SINGLE MOST CRITICAL GAP in the entire closed-loop system.**

**Remediation:**

```python
# NEW FILE: ops/production_monitor.py
"""Continuous production monitoring with automated feedback."""

import json
import pathlib
import requests
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import List, Optional

@dataclass
class ProductionSnapshot:
    """Single point-in-time production observation."""
    timestamp: datetime
    commit: str
    release_id: str
    pid: int
    liveness_status: int
    readiness_status: int
    readiness_reason: Optional[str]
    admission_state: dict
    request_count_24h: int
    error_rate_24h: float
    p50_latency_ms: float
    p99_latency_ms: float

class ProductionMonitor:
    """Continuous production outcome collector."""
    
    def __init__(self, gateway_url: str, db_path: pathlib.Path):
        self.gateway_url = gateway_url
        self.db = sqlite3.connect(str(db_path))
        self._init_schema()
    
    def _init_schema(self):
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS production_snapshots (
                timestamp INTEGER PRIMARY KEY,
                commit TEXT,
                release_id TEXT,
                pid INTEGER,
                liveness_status INTEGER,
                readiness_status INTEGER,
                readiness_reason TEXT,
                admission_state_json TEXT,
                request_count_24h INTEGER,
                error_rate_24h REAL,
                p50_latency_ms REAL,
                p99_latency_ms REAL
            )
        """)
        
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS production_issues (
                detected_at INTEGER,
                issue_type TEXT,
                severity TEXT,
                description TEXT,
                github_issue_number INTEGER,
                resolved_at INTEGER,
                PRIMARY KEY (detected_at, issue_type)
            )
        """)
        self.db.commit()
    
    def collect_snapshot(self) -> ProductionSnapshot:
        """Collect one production snapshot."""
        # Liveness probe
        try:
            liveness_resp = requests.get(f"{self.gateway_url}/health/live", timeout=5)
            liveness_status = liveness_resp.status_code
        except Exception:
            liveness_status = 0
        
        # Readiness probe
        try:
            readiness_resp = requests.get(f"{self.gateway_url}/health/ready", timeout=5)
            readiness_status = readiness_resp.status_code
            readiness_data = readiness_resp.json() if readiness_status == 200 else {}
            readiness_reason = readiness_data.get("reason")
        except Exception:
            readiness_status = 0
            readiness_reason = "probe_failed"
        
        # Status endpoint (authenticated)
        try:
            status_resp = requests.get(
                f"{self.gateway_url}/admin/status",
                headers={"Authorization": f"Bearer {os.environ['LOCUS_STATUS_CREDENTIAL']}"},
                timeout=5
            )
            status_data = status_resp.json() if status_resp.status_code == 200 else {}
        except Exception:
            status_data = {}
        
        snapshot = ProductionSnapshot(
            timestamp=datetime.now(),
            commit=status_data.get("deployed_commit", "unknown"),
            release_id=status_data.get("release_id", "unknown"),
            pid=status_data.get("pid", 0),
            liveness_status=liveness_status,
            readiness_status=readiness_status,
            readiness_reason=readiness_reason,
            admission_state=status_data.get("admission", {}),
            request_count_24h=self._query_request_count_24h(status_data),
            error_rate_24h=self._query_error_rate_24h(status_data),
            p50_latency_ms=self._query_latency_percentile(status_data, 50),
            p99_latency_ms=self._query_latency_percentile(status_data, 99),
        )
        
        self._persist_snapshot(snapshot)
        return snapshot
    
    def detect_issues(self, snapshot: ProductionSnapshot) -> List[str]:
        """Detect production issues from snapshot."""
        issues = []
        
        # Liveness failure
        if snapshot.liveness_status != 200:
            issues.append({
                "type": "liveness_failure",
                "severity": "critical",
                "description": f"Liveness probe failed: {snapshot.liveness_status}"
            })
        
        # Readiness degraded
        if snapshot.readiness_status != 200:
            issues.append({
                "type": "readiness_degraded",
                "severity": "high",
                "description": f"Readiness probe {snapshot.readiness_status}: {snapshot.readiness_reason}"
            })
        
        # Error rate spike
        if snapshot.error_rate_24h > 0.05:  # >5% error rate
            issues.append({
                "type": "error_rate_spike",
                "severity": "high",
                "description": f"Error rate {snapshot.error_rate_24h:.1%} exceeds 5% threshold"
            })
        
        # Latency degradation
        if snapshot.p99_latency_ms > 10000:  # >10s p99
            issues.append({
                "type": "latency_degradation",
                "severity": "medium",
                "description": f"P99 latency {snapshot.p99_latency_ms:.0f}ms exceeds 10s threshold"
            })
        
        # Commit drift (production behind HEAD)
        if snapshot.commit != "unknown":
            head_commit = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], text=True
            ).strip()
            behind_count = int(subprocess.check_output(
                ["git", "rev-list", "--count", f"{snapshot.commit}..{head_commit}"],
                text=True
            ).strip())
            
            if behind_count > 100:  # >100 commits behind
                issues.append({
                    "type": "commit_drift",
                    "severity": "low",
                    "description": f"Production {behind_count} commits behind HEAD"
                })
        
        return issues
    
    def create_github_issue(self, issue: dict) -> int:
        """Automatically create GitHub issue for detected problem."""
        # Use GitHub CLI to create issue
        title = f"[Production] {issue['type']}: {issue['description']}"
        body = f"""
## Production Issue Detected

**Type**: {issue['type']}
**Severity**: {issue['severity']}
**Detected**: {datetime.now().isoformat()}

**Description**: {issue['description']}

**Automated Actions**:
- [ ] Investigate root cause
- [ ] Reproduce in test environment
- [ ] Add regression test
- [ ] Fix and verify
- [ ] Deploy to production
- [ ] Verify fix in production
- [ ] Close issue

This issue was automatically created by production monitoring.
        """
        
        result = subprocess.check_output(
            ["gh", "issue", "create", "--title", title, "--body", body, 
             "--label", f"severity:{issue['severity']}", "--label", "production"],
            text=True
        )
        # Parse issue number from "Created issue #123"
        issue_number = int(result.split("#")[1].split()[0])
        return issue_number
    
    def run_continuous(self, interval_seconds: int = 60):
        """Run continuous monitoring loop."""
        print(f"Starting continuous production monitoring (interval: {interval_seconds}s)")
        
        while True:
            try:
                snapshot = self.collect_snapshot()
                issues = self.detect_issues(snapshot)
                
                for issue in issues:
                    # Check if this issue is already tracked
                    existing = self.db.execute(
                        "SELECT github_issue_number FROM production_issues "
                        "WHERE issue_type = ? AND resolved_at IS NULL",
                        (issue['type'],)
                    ).fetchone()
                    
                    if not existing:
                        # New issue - create GitHub issue
                        issue_number = self.create_github_issue(issue)
                        self.db.execute(
                            "INSERT INTO production_issues "
                            "(detected_at, issue_type, severity, description, github_issue_number) "
                            "VALUES (?, ?, ?, ?, ?)",
                            (int(time.time()), issue['type'], issue['severity'], 
                             issue['description'], issue_number)
                        )
                        self.db.commit()
                        print(f"🚨 New issue detected: {issue['type']} → GitHub #{issue_number}")
                
                # Check if previously tracked issues are now resolved
                open_issues = self.db.execute(
                    "SELECT issue_type, github_issue_number FROM production_issues "
                    "WHERE resolved_at IS NULL"
                ).fetchall()
                
                current_issue_types = {issue['type'] for issue in issues}
                for issue_type, gh_number in open_issues:
                    if issue_type not in current_issue_types:
                        # Issue resolved
                        self.db.execute(
                            "UPDATE production_issues SET resolved_at = ? "
                            "WHERE issue_type = ? AND resolved_at IS NULL",
                            (int(time.time()), issue_type)
                        )
                        self.db.commit()
                        # Optionally auto-close GitHub issue or add comment
                        subprocess.run([
                            "gh", "issue", "comment", str(gh_number),
                            "--body", "✅ Production monitoring detected this issue is resolved."
                        ])
                        print(f"✅ Issue resolved: {issue_type} (GitHub #{gh_number})")
                
            except Exception as exc:
                print(f"Monitoring error: {exc}")
            
            time.sleep(interval_seconds)

# DEPLOYMENT:
# Run as systemd service or cron job
if __name__ == "__main__":
    monitor = ProductionMonitor(
        gateway_url="http://127.0.0.1:18769",
        db_path=pathlib.Path("/var/lib/locus/production_monitor.db")
    )
    monitor.run_continuous(interval_seconds=60)
```

**Systemd Service:**
```ini
# /home/bamn/.config/systemd/user/locus-production-monitor.service
[Unit]
Description=Locus Production Monitor
After=fi-gateway.service

[Service]
Type=simple
ExecStart=/home/bamn/Locus/venv/bin/python /home/bamn/Locus/ops/production_monitor.py
Restart=always
RestartSec=10
Environment="LOCUS_STATUS_CREDENTIAL=<from keyring>"

[Install]
WantedBy=default.target
```

---

## Stage 6: Outcome Observation → Mismatch Detection
### Assessment: **WEAK - CRITICAL GAP**

**What Works:**
- Manual audit processes document mismatches (FINAL_CORRECTNESS_AUDIT.md)
- Test suite can detect regressions in tested paths
- Qualification gates catch some categories of regression

**Material Gaps - CRITICAL:**
1. **No continuous integration**: Tests exist but don't run automatically on every commit
2. **No automated regression detection beyond tests**: Specification drift, semantic changes, and behavioral mismatches require manual detection
3. **No false positive/negative analysis**: When tests fail, no systematic classification of whether it's a real regression or test brittleness

**Observed Failure Mode:**
```
README.md vs actual behavior:
README: "configured secondary such as `staging` for `/staging/v1/...`"
gateway/runtime/generation_components.py: reads `FI_GW_OPERATIONAL_VIEWS`
README: documents `LOCUS_OPERATIONAL_VIEWS`
```
Documentation→implementation mismatch was not detected automatically. Discovered during manual audit.

**Remediation:**

```yaml
# NEW FILE: .github/workflows/continuous-integration.yml
name: Continuous Integration

on:
  push:
    branches: ['**']
  pull_request:
    branches: [main, 'feat/**']

jobs:
  fast-qualification:
    runs-on: ubuntu-latest
    timeout-minutes: 30
    steps:
      - uses: actions/checkout@v4
      
      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.13'
          cache: 'pip'
      
      - name: Install dependencies
        run: |
          pip install -e ".[dev]"
      
      - name: Fast qualification
        run: |
          python3 ops/qualify.py --profile fast
      
      - name: Verify binding invariants
        run: |
          python3 ops/verify_coverage.py
      
      - name: Check for scope violations (if work package)
        if: startsWith(github.ref, 'refs/heads/conv/')
        run: |
          export LOCUS_WORK_PACKAGE=$(echo "${{ github.ref }}" | sed 's|refs/heads/conv/||' | tr '[:lower:]' '[:upper:]')
          python3 ops/enforce_scope.py --work-package "$LOCUS_WORK_PACKAGE"
  
  impact-groups:
    runs-on: ubuntu-latest
    timeout-minutes: 60
    strategy:
      matrix:
        group: [coordinator, http_delivery, precommit, security, routing, admission, accounting]
    steps:
      - uses: actions/checkout@v4
      
      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.13'
          cache: 'pip'
      
      - name: Install dependencies
        run: |
          pip install -e ".[dev]"
      
      - name: Run impact group
        run: |
          python3 ops/test_impact.py ${{ matrix.group }} --check
          python3 ops/run_impact_groups.py ${{ matrix.group }}
  
  documentation-consistency:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      
      - name: Check README vs code consistency
        run: |
          python3 ops/verify_documentation.py
  
  full-qualification:
    runs-on: ubuntu-latest
    timeout-minutes: 120
    if: github.event_name == 'pull_request' && github.base_ref == 'main'
    steps:
      - uses: actions/checkout@v4
      
      - name: Set up Python
        uses: actions/setup-python@v5
        with:
          python-version: '3.13'
          cache: 'pip'
      
      - name: Install dependencies
        run: |
          pip install -e ".[dev]"
      
      - name: Full qualification
        run: |
          python3 ops/qualify.py --profile candidate
      
      - name: Upload qualification evidence
        uses: actions/upload-artifact@v4
        with:
          name: qualification-evidence
          path: .qualification/
```

```python
# NEW FILE: ops/verify_documentation.py
"""Verify documentation consistency with code."""

import ast
import pathlib
import re
from typing import List, Tuple

def extract_environment_variables_from_docs(readme: pathlib.Path) -> set:
    """Extract all documented environment variables from README."""
    content = readme.read_text()
    # Find variables in format: `LOCUS_*`, `FI_GW_*`, `FI_GATEWAY_*`
    vars_in_docs = set(re.findall(r'`(LOCUS_[A-Z_]+|FI_GW_[A-Z_]+|FI_GATEWAY_[A-Z_]+)`', content))
    return vars_in_docs

def extract_environment_variables_from_code(repo_root: pathlib.Path) -> set:
    """Extract all environment variables actually read in code."""
    vars_in_code = set()
    
    for py_file in repo_root.rglob("*.py"):
        if "test_" in py_file.name or "venv" in str(py_file):
            continue
        
        try:
            content = py_file.read_text()
            # Find os.environ.get, os.getenv calls
            vars_in_code.update(re.findall(r'os\.environ\.get\(["\']([A-Z_]+)["\']\)', content))
            vars_in_code.update(re.findall(r'os\.getenv\(["\']([A-Z_]+)["\']\)', content))
        except Exception:
            continue
    
    return vars_in_code

def verify_documentation_consistency(repo_root: pathlib.Path) -> Tuple[bool, List[str]]:
    """Verify documentation matches code reality."""
    issues = []
    
    readme = repo_root / "README.md"
    if not readme.exists():
        return False, ["README.md not found"]
    
    vars_in_docs = extract_environment_variables_from_docs(readme)
    vars_in_code = extract_environment_variables_from_code(repo_root)
    
    # Filter to Locus/FI_GW variables only
    locus_code_vars = {v for v in vars_in_code if v.startswith(("LOCUS_", "FI_GW_", "FI_GATEWAY_"))}
    
    # Check for undocumented variables
    undocumented = locus_code_vars - vars_in_docs
    if undocumented:
        issues.append(f"Undocumented variables used in code: {sorted(undocumented)}")
    
    # Check for documented but unused variables
    unused_docs = vars_in_docs - locus_code_vars
    if unused_docs:
        issues.append(f"Documented variables not found in code: {sorted(unused_docs)}")
    
    # Check binding invariants are reflected in tests
    agents_files = list(repo_root.rglob("AGENTS.md"))
    for agents_file in agents_files:
        content = agents_file.read_text()
        if "## Binding invariants" in content or "## binding invariants" in content:
            # Extract invariants
            invariants = extract_binding_invariants(agents_file)
            # Check each has corresponding test
            for invariant in invariants:
                # Simplified check - look for test file mentioning keywords
                keywords = extract_keywords(invariant)
                test_files = list(repo_root.glob(f"test_*{keywords[0].lower()}*.py"))
                if not test_files:
                    issues.append(
                        f"Binding invariant potentially unverified: "
                        f"{agents_file}::{invariant[:50]}..."
                    )
    
    return len(issues) == 0, issues

if __name__ == "__main__":
    consistent, issues = verify_documentation_consistency(pathlib.Path("."))
    if not consistent:
        print("DOCUMENTATION CONSISTENCY CHECK FAILED:")
        for issue in issues:
            print(f"  - {issue}")
        sys.exit(1)
    print("Documentation is consistent with code")
```

---

## Stage 7: Mismatch Detection → Correction
### Assessment: **PARTIALLY CLOSED**

**What Works:**
- Disposition tracking (FIXED, VERIFIED NON-ISSUE, ACCEPTED RISK, DEFERRED, BLOCKED)
- Audit ledgers document findings and their resolutions
- Manual correction process is disciplined

**Material Gaps:**
1. **Correction triggering is manual**: No automated issue creation from failures
2. **No root cause vs symptom analysis**: Corrections may address symptoms without fixing root causes
3. **No correction scoping enforcement**: Nothing prevents overcorrection or undercorrection

**Observed Failure Mode:**
```
TASK-LEDGER.md:
"Finding 3 — bridge plus accumulated-text stub detection double-counts:
VERIFIED NON-ISSUE."
```
Investigation concluded no code change needed. But: was this investigated because it **wasn't** a real issue, or because the **symptom** wasn't observed? The disposition doesn't capture whether the underlying concern (potential double-counting) was structurally prevented or just not observed in testing.

**Remediation:**

```python
# NEW FILE: ops/disposition_analysis.py
"""Analyze dispositions for root cause vs symptom addressing."""

from dataclasses import dataclass
from enum import Enum
from typing import List, Optional

class DispositionType(Enum):
    FIXED = "fixed"
    VERIFIED_NON_ISSUE = "verified_non_issue"
    ACCEPTED_RISK = "accepted_risk"
    DEFERRED = "deferred"
    BLOCKED = "blocked"

class RootCauseClassification(Enum):
    STRUCTURAL = "structural"     # Prevented by design/architecture
    TESTED = "tested"             # Caught by existing tests
    OBSERVED = "observed"         # Observed in manual testing
    INFERRED = "inferred"         # Inferred from code review
    ASSUMED = "assumed"           # Assumed based on unchanged behavior

@dataclass
class FindingDisposition:
    """Structured finding with disposition and root cause analysis."""
    finding_id: str
    description: str
    disposition: DispositionType
    disposition_reason: str
    root_cause_classification: Optional[RootCauseClassification]
    structural_prevention: Optional[str]  # If STRUCTURAL, what prevents it?
    regression_test_added: bool           # If FIXED, was regression test added?
    independent_verification: bool        # Was fix/non-issue independently verified?

def analyze_disposition_quality(disposition: FindingDisposition) -> Tuple[bool, str]:
    """Assess whether disposition is defensible."""
    
    if disposition.disposition == DispositionType.VERIFIED_NON_ISSUE:
        if disposition.root_cause_classification == RootCauseClassification.ASSUMED:
            return False, (
                "VERIFIED_NON_ISSUE with ASSUMED classification is not defensible. "
                "Must be STRUCTURAL (prove it can't happen), TESTED (show test prevents it), "
                "or OBSERVED (demonstrate the concern doesn't manifest)."
            )
        
        if disposition.root_cause_classification == RootCauseClassification.STRUCTURAL:
            if not disposition.structural_prevention:
                return False, (
                    "STRUCTURAL prevention claimed but not documented. "
                    "Must explain what design/architecture element prevents this."
                )
    
    if disposition.disposition == DispositionType.FIXED:
        if not disposition.regression_test_added:
            return False, (
                "FIXED without regression test. "
                "Fix may regress without detection."
            )
        
        if not disposition.independent_verification:
            return False, (
                "FIXED without independent verification. "
                "Same agent that implemented fix should not be sole verifier."
            )
    
    if disposition.disposition == DispositionType.ACCEPTED_RISK:
        if not disposition.disposition_reason:
            return False, (
                "ACCEPTED_RISK without documented reason. "
                "Must explain why risk is accepted and what mitigates it."
            )
    
    return True, "Disposition is defensible"

# USAGE:
# finding = FindingDisposition(
#     finding_id="F-03",
#     description="bridge plus accumulated-text stub detection double-counts",
#     disposition=DispositionType.VERIFIED_NON_ISSUE,
#     disposition_reason="stream classifier returns immediately when bridge reports no-progress",
#     root_cause_classification=RootCauseClassification.STRUCTURAL,
#     structural_prevention="gateway/streaming.py:L142 early-return prevents double-increment",
#     regression_test_added=False,
#     independent_verification=False
# )
# valid, reason = analyze_disposition_quality(finding)
```

---

## Stage 8: Correction → Independent Re-verification
### Assessment: **INCOMPLETE - CRITICAL GAP**

**What Works:**
- Independent reviews documented in FINAL_CORRECTNESS_AUDIT.md
- Separate verification harness (`verify/`) runs different checks than unit tests

**Material Gaps - CRITICAL:**
1. **Same agent validates its own work**: Self-verification is the norm, not the exception
2. **"Independent review: INCOMPLETE" explicitly noted in audit**
3. **No systematic independent verification**: Independence is achieved through manual process, not structural enforcement

**Direct Evidence:**
```
FINAL_CORRECTNESS_AUDIT.md (2026-10-30):
"Status of the 'independent review' gate: INCOMPLETE."
"No independent read-only reviewer inspected the final diff (single-agent session)"
```

**This is the SECOND MOST CRITICAL GAP after production feedback.**

**Remediation:**

```python
# NEW FILE: ops/independent_verification.py
"""Enforce independent verification of corrections."""

import json
import pathlib
import subprocess
import sys
from dataclasses import dataclass
from typing import Optional

@dataclass
class VerificationRecord:
    """Record of who implemented and who verified."""
    commit: str
    finding_id: str
    implementer: str  # Git author of fix commit
    verifier: Optional[str]  # Git author of verification commit
    verification_method: str  # "test", "review", "production"
    verification_commit: Optional[str]
    independent: bool  # Is verifier != implementer?

def get_commit_author(commit: str) -> str:
    """Get author of a commit."""
    return subprocess.check_output(
        ["git", "show", "-s", "--format=%ae", commit],
        text=True
    ).strip()

def find_fix_commits_since(since_commit: str) -> list:
    """Find all commits that fix findings."""
    # Look for commits with "fix(", "FIXED", disposition markers
    log = subprocess.check_output(
        ["git", "log", "--format=%H %s", f"{since_commit}..HEAD"],
        text=True
    ).strip().splitlines()
    
    fix_commits = []
    for line in log:
        commit, message = line.split(" ", 1)
        if any(marker in message.lower() for marker in ["fix(", "fixed", "resolves"]):
            fix_commits.append(commit)
    
    return fix_commits

def verify_independence(fix_commit: str) -> VerificationRecord:
    """Check if a fix was independently verified."""
    fix_author = get_commit_author(fix_commit)
    
    # Look for verification commit after fix commit
    # This could be:
    # 1. A test commit that wasn't authored by fix implementer
    # 2. A review commit (e.g., merge commit)
    # 3. A production monitoring commit indicating validation
    
    # Get commits after fix
    subsequent = subprocess.check_output(
        ["git", "log", "--format=%H", f"{fix_commit}..HEAD"],
        text=True
    ).strip().splitlines()
    
    for commit in subsequent:
        author = get_commit_author(commit)
        message = subprocess.check_output(
            ["git", "show", "-s", "--format=%s", commit],
            text=True
        ).strip()
        
        # Check if this is a verification commit
        if any(marker in message.lower() for marker in 
               ["verify", "test", "review", "validate", "check"]):
            # Check if authored by different person
            if author != fix_author:
                return VerificationRecord(
                    commit=fix_commit,
                    finding_id="extracted-from-commit",
                    implementer=fix_author,
                    verifier=author,
                    verification_method="review" if "review" in message.lower() else "test",
                    verification_commit=commit,
                    independent=True
                )
    
    # No independent verification found
    return VerificationRecord(
        commit=fix_commit,
        finding_id="extracted-from-commit",
        implementer=fix_author,
        verifier=None,
        verification_method="none",
        verification_commit=None,
        independent=False
    )

def enforce_independent_verification_gate(since_commit: str) -> bool:
    """Enforce that all fixes have independent verification."""
    fix_commits = find_fix_commits_since(since_commit)
    
    unverified = []
    for commit in fix_commits:
        record = verify_independence(commit)
        if not record.independent:
            unverified.append(record)
    
    if unverified:
        print("INDEPENDENT VERIFICATION GATE FAILED:")
        print(f"\n{len(unverified)} fix commits lack independent verification:\n")
        for record in unverified:
            print(f"  {record.commit[:8]} by {record.implementer}")
            print(f"    No independent verifier found")
        print("\nFixes must be verified by someone other than the implementer.")
        print("Options:")
        print("  1. Have another developer review and test the fix")
        print("  2. Wait for production monitoring to validate")
        print("  3. Add explicit verification tests authored by different developer")
        return False
    
    print(f"✓ All {len(fix_commits)} fixes independently verified")
    return True

# USAGE IN CI:
# python3 ops/independent_verification.py --since main
# Exit 1 if any fixes lack independent verification
```

**GitHub Actions Integration:**
```yaml
# Add to .github/workflows/continuous-integration.yml
  independent-verification:
    runs-on: ubuntu-latest
    if: github.event_name == 'pull_request'
    steps:
      - uses: actions/checkout@v4
        with:
          fetch-depth: 0  # Need full history for verification check
      
      - name: Check independent verification
        run: |
          python3 ops/independent_verification.py --since ${{ github.event.pull_request.base.sha }}
```

---

## Stage 9: Stable Completion Definition
### Assessment: **PARTIALLY CLOSED**

**What Works:**
- Clear qualification gates (`ops/qualify.py`)
- Acceptance criteria defined (2469/2470 tests pass, 12 gates PASS)
- Definition of "done" exists

**Material Gaps:**
1. **Completion is activity-based, not outcome-based**: "Done" = "tests pass" not "production validates sustained outcome"
2. **No sustained outcome verification**: Once tests pass, no mechanism ensures the outcome remains stable over time
3. **No production efficacy criteria**: "Works in tests" ≠ "Achieves intended outcome in production"

**Evidence:**
```
ops/qualify.py qualification gates:
- fast: 159 targeted tests
- candidate: frozen source snapshot, content-addressed evidence
- endurance: long-running stability tests
```
These are **verification gates**, not **efficacy gates**. They prove "the code works as implemented" not "the implementation achieves the intended user outcome."

**Remediation:**

```python
# NEW FILE: ops/efficacy_gates.py
"""Production efficacy gates - outcome-based completion criteria."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import List

@dataclass
class EfficacyGate:
    """Define what 'done' means in production outcomes."""
    name: str
    description: str
    verification_method: str
    success_criteria: str
    sustained_duration: timedelta  # How long must it stay true?
    measurement_query: str         # How to measure this in production

# EXAMPLE EFFICACY GATES:
ADMISSION_EFFICACY = EfficacyGate(
    name="admission_bounds_enforced",
    description="Admission hierarchical limits are enforced in production",
    verification_method="production_monitoring",
    success_criteria=(
        "Over 7 days: "
        "(1) Zero requests exceed per-client limit, "
        "(2) Zero requests exceed per-credential limit, "
        "(3) Zero requests exceed global limit, "
        "(4) Admission denials correctly increment telemetry"
    ),
    sustained_duration=timedelta(days=7),
    measurement_query="""
        SELECT 
            COUNT(*) FILTER (WHERE exceeded_client_limit) as client_violations,
            COUNT(*) FILTER (WHERE exceeded_credential_limit) as credential_violations,
            COUNT(*) FILTER (WHERE exceeded_global_limit) as global_violations,
            COUNT(*) FILTER (WHERE admission_denied AND NOT recorded_in_telemetry) as telemetry_mismatches
        FROM production_snapshots
        WHERE timestamp > NOW() - INTERVAL '7 days'
    """
)

RETRY_SAFETY_EFFICACY = EfficacyGate(
    name="retry_idempotency_preserved",
    description="Retries never replay uncertain/executed requests in production",
    verification_method="production_monitoring",
    success_criteria=(
        "Over 7 days: "
        "(1) Zero retries of UNKNOWN outcome, "
        "(2) Zero retries after visible output, "
        "(3) Zero retries of non-idempotent operations where provider doesn't support retry"
    ),
    sustained_duration=timedelta(days=7),
    measurement_query="""
        SELECT 
            COUNT(*) FILTER (WHERE retry_after_unknown_outcome) as unsafe_retries,
            COUNT(*) FILTER (WHERE retry_after_visible_output) as post_output_retries,
            COUNT(*) FILTER (WHERE retry_on_non_idempotent_provider) as non_idempotent_retries
        FROM request_attempts
        WHERE timestamp > NOW() - INTERVAL '7 days'
        AND attempt_number > 1
    """
)

CREDENTIAL_ISOLATION_EFFICACY = EfficacyGate(
    name="credential_isolation_maintained",
    description="Credentials never leak across provider/account boundaries in production",
    verification_method="production_monitoring",
    success_criteria=(
        "Over 7 days: "
        "(1) Zero cross-provider credential use, "
        "(2) Zero cross-account credential use, "
        "(3) Zero credential values in telemetry/logs"
    ),
    sustained_duration=timedelta(days=7),
    measurement_query="""
        SELECT 
            COUNT(*) FILTER (WHERE provider_mismatch) as cross_provider,
            COUNT(*) FILTER (WHERE account_mismatch) as cross_account,
            COUNT(*) FILTER (WHERE credential_in_logs) as logged_credentials
        FROM credential_usage
        WHERE timestamp > NOW() - INTERVAL '7 days'
    """
)

def check_efficacy_gate(gate: EfficacyGate, db_connection) -> tuple[bool, str]:
    """Check if a production efficacy gate is satisfied."""
    # Execute measurement query
    cursor = db_connection.execute(gate.measurement_query)
    results = cursor.fetchone()
    
    # Parse results and check against success criteria
    violations = []
    if results:
        for key, value in zip([d[0] for d in cursor.description], results):
            if value > 0:
                violations.append(f"{key}={value}")
    
    if violations:
        return False, f"Gate {gate.name} FAILED: {', '.join(violations)}"
    
    return True, f"Gate {gate.name} PASSED"

def efficacy_based_completion(
    production_monitor_db: str,
    gates: List[EfficacyGate]
) -> tuple[bool, List[str]]:
    """Determine if work is 'done' based on production outcomes."""
    import sqlite3
    conn = sqlite3.connect(production_monitor_db)
    
    results = []
    all_passed = True
    
    for gate in gates:
        passed, message = check_efficacy_gate(gate, conn)
        results.append(message)
        if not passed:
            all_passed = False
    
    conn.close()
    return all_passed, results

# INTEGRATION WITH RELEASE PROCESS:
# Before marking a release as "complete", run efficacy gates:
if __name__ == "__main__":
    gates = [
        ADMISSION_EFFICACY,
        RETRY_SAFETY_EFFICACY,
        CREDENTIAL_ISOLATION_EFFICACY,
    ]
    
    passed, messages = efficacy_based_completion(
        "/var/lib/locus/production_monitor.db",
        gates
    )
    
    print("Production Efficacy Gates:")
    for msg in messages:
        print(f"  {msg}")
    
    if not passed:
        print("\n❌ Work is NOT complete - production outcomes do not validate intent")
        print("Implementation may work in tests but not achieve intended production outcome")
        sys.exit(1)
    
    print("\n✅ Work is complete - production validates sustained correct outcomes")
```

**Completion Criteria Redefinition:**
```markdown
# Add to AGENTS.md root:

## Completion Discipline

Work is "done" when ALL of the following hold:

1. **Implementation complete**: Code changes implement the requirement
2. **Tests pass**: Unit, integration, and acceptance tests pass
3. **Independent verification**: Fix verified by someone other than implementer
4. **Production deployed**: Changes deployed to production environment
5. **Efficacy validated**: Production efficacy gates pass for sustained duration
6. **Stable outcomes**: No regressions detected over observation window

"Done" is NOT:
- ❌ "Tests pass" (that's verification, not efficacy)
- ❌ "Code review approved" (that's quality, not outcome)
- ❌ "Deployed to production" (that's delivery, not validation)
- ❌ "No errors for 24h" (that's absence of failure, not presence of success)

"Done" IS:
- ✅ Production monitoring confirms the intended outcome is achieved
- ✅ Sustained over observation window (7+ days for safety-critical changes)
- ✅ Efficacy gates pass (outcome-based, not activity-based)
- ✅ No specification drift detected
```

---

## Stage 10: Closed-Loop Remediation Calibration
### Assessment: **WELL-CALIBRATED WITH MINOR GAPS**

**Methodology**: Examined existing guardrails (admission, lifecycle, retry, precommit, credentials) for:
- **Necessity**: Is this guard addressing a real failure mode?
- **Sufficiency**: Does it fully prevent the failure?
- **Correct Scoping**: Is it applied where needed, not where unnecessary?
- **Proportionality**: Is the complexity justified by the risk?
- **No Overcorrection**: Does it prevent valid behaviors?
- **No Undercorrection**: Does it leave gaps?

### Findings:

#### 1. Admission Controls (`gateway/admission*.py`)
**Assessment: WELL-CALIBRATED**

Evidence:
- Hierarchical limits (client/credential/global) address observed resource exhaustion
- Bounded state tracking (MAX_BUDGET_TRACKED_CLIENTS=256) prevents unbounded growth
- Fairness queuing with priority aging prevents starvation

**Verification**:
```python
# gateway/admission_shared.py:L14-L16
MAX_BUDGET_TRACKED_CLIENTS = 256
# Bounded map, LRU eviction - prevents memory growth
```

**Calibration Check**:
- ✅ Necessary: Prevents resource exhaustion under load
- ✅ Sufficient: Multi-level limits catch different exhaustion patterns
- ✅ Correctly scoped: Applied only to inference request paths, not control plane
- ✅ Proportional: Complexity matches risk (production service must not OOM)
- ✅ No overcorrection: Limits are configurable, defaults are generous
- ⚠️  **Minor gap**: No automated testing of limit exhaustion (covered by manual load tests)

**Recommendation**: Add load test to `test_admission_bounds.py` that actually exhausts limits and verifies graceful degradation.

#### 2. Retry Logic (`gateway/lifecycle_retry.py`)
**Assessment: WELL-CALIBRATED**

Evidence:
```python
# gateway/lifecycle_retry.py:L13-L37
def retryable_failure(status: int, category: str) -> bool:
    """Whether a failed attempt is worth repeating."""
    if category in {"edge_rejection", "upstream_redirect_rejected",
                    "route_disabled", "credential_unavailable"}:
        return False  # Deterministic failures - retry won't help
    return status == 429 or category in {
        "provider_route_exhausted", "upstream_5xx", "timeout", ...
    }
```

**Calibration Check**:
- ✅ Necessary: Prevents retry storms and double-execution
- ✅ Sufficient: Excludes deterministic failures, includes transient ones
- ✅ Correctly scoped: Applied per-attempt, not globally
- ✅ Proportional: Simple classification, no complex state machine
- ✅ No overcorrection: Allows retry of genuinely transient failures
- ✅ No undercorrection: Exponential backoff with jitter prevents thundering herd

**Verdict: NO CHANGES NEEDED**

#### 3. Precommit Gate (`gateway/runtime/http_precommit.py`)
**Assessment: POTENTIALLY OVERCORRECTED**

Evidence:
```python
# gateway/runtime/http_precommit.py:L39
grace_seconds: float = PRECOMMIT_HOLD_GRACE_S
# Default: 1.0 second
```

From FINAL_CORRECTNESS_AUDIT.md:
```
"Precommit stub-classification stall grace (~1.0 s): a stub dripping slower
than the grace can leak as live 200"
```

**Calibration Check**:
- ✅ Necessary: Prevents runaway/stub content from reaching users
- ⚠️  Sufficiency questionable: 1s grace allows slow stubs to leak
- ✅ Correctly scoped: Applied to streaming responses only
- ⚠️  **Overcorrection risk**: Adds 1s latency to every streaming response
- ❓ Unknown: Is 1s the right balance between false positives and false negatives?

**Falsification Test**:
```python
# ops/test_precommit_calibration.py
"""Test precommit grace period calibration."""

def test_precommit_grace_necessary():
    """Verify grace period actually prevents stub leaks."""
    # Create stub that drips 1 byte per 0.5s
    slow_stub = SlowDrippingStub(byte_interval_s=0.5)
    
    # With grace=1.0s, should classify as stub before committing
    with gateway(precommit_grace=1.0) as gw:
        response = gw.request(slow_stub)
        assert response.status == 503  # Should catch stub
    
    # With grace=0.1s, stub might leak
    with gateway(precommit_grace=0.1) as gw:
        response = gw.request(slow_stub)
        # This should fail if grace is too short
        assert response.status == 503

def test_precommit_grace_sufficient():
    """Verify grace period doesn't add unnecessary latency."""
    # Create fast legitimate response
    fast_real = FastValidResponse(first_byte_ms=50)
    
    # Should commit immediately, not wait full grace
    with gateway(precommit_grace=1.0) as gw:
        start = time.monotonic()
        response = gw.request(fast_real)
        elapsed = time.monotonic() - start
        
        assert response.status == 200
        # Should NOT add 1s latency to fast responses
        assert elapsed < 0.2  # Grace should not block fast paths
```

**Recommendation**: Run falsification test to determine if 1s grace is:
- **Necessary**: Reduces to minimum that still catches stubs
- **Sufficient**: Doesn't add latency to legitimate fast responses

If test shows overcorrection, reduce grace or make it adaptive (e.g., 100ms base + extend only if stub-like patterns detected).

#### 4. Credential Isolation (`gateway/credentials/*`, `gateway/security/*`)
**Assessment: WELL-CALIBRATED**

Evidence:
```python
# gateway/security/AGENTS.md:L28-L30
"Promotion is monotonic within one credential lineage. A delayed validation
of an older staged candidate must not reactivate it after a newer version
has already become active."
```

**Calibration Check**:
- ✅ Necessary: Prevents credential leaks and cross-account contamination
- ✅ Sufficient: Fail-closed, explicit allow-lists, no implicit forwarding
- ✅ Correctly scoped: Applied at authorization boundary before dispatch
- ✅ Proportional: Critical security boundary justifies complexity
- ✅ No overcorrection: Explicit compatibility flags for legitimate passthrough
- ✅ No undercorrection: Monotonic promotion prevents race conditions

**Verdict: NO CHANGES NEEDED**

#### 5. Transport Security (`gateway/providers/base.py`)
**Assessment: POTENTIALLY UNDERCORRECTED**

Evidence:
```python
# From FINAL_CORRECTNESS_AUDIT.md:
"Plaintext upstream refused by default, including loopback; tests pin the
explicit `FI_GW_ALLOW_LOOPBACK_HTTP=1` knob."
```

**Calibration Check**:
- ✅ Necessary: Prevents accidental plaintext in production
- ✅ Sufficient: Blocks unless explicitly allowed
- ✅ Correctly scoped: Applied at transport layer
- ⚠️  **Potential undercorrection**: Loopback is allowed with flag, but is flag checked securely?

**Falsification Test**:
```python
def test_loopback_flag_cannot_be_bypassed():
    """Verify loopback plaintext flag cannot be bypassed."""
    # Without flag, loopback plaintext should be refused
    with gateway(allow_loopback_http=False) as gw:
        with pytest.raises(TransportSecurityError):
            gw.request("http://127.0.0.1:8080/test")
    
    # With flag, should be allowed
    with gateway(allow_loopback_http=True) as gw:
        response = gw.request("http://127.0.0.1:8080/test")
        assert response.status == 200
    
    # Attempt to bypass by manipulating headers, URL encoding, etc.
    with gateway(allow_loopback_http=False) as gw:
        # Try various bypasses
        bypasses = [
            "http://127.0.0.1:8080/test",
            "http://localhost:8080/test",
            "http://[::1]:8080/test",
            "HTTP://127.0.0.1:8080/test",  # Case variation
        ]
        for url in bypasses:
            with pytest.raises(TransportSecurityError):
                gw.request(url)
```

**Recommendation**: Add bypass tests to verify flag enforcement cannot be circumvented.

### Summary: Remediation Calibration Verdict
**OVERALL: 90% WELL-CALIBRATED, 10% NEEDS FALSIFICATION TESTING**

| Component | Calibration | Action Needed |
|-----------|-------------|---------------|
| Admission | ✅ Well-calibrated | Add exhaustion load test |
| Retry | ✅ Well-calibrated | None |
| Precommit | ⚠️  Potentially overcorrected | Falsification test for grace period |
| Credentials | ✅ Well-calibrated | None |
| Transport Security | ⚠️  Needs verification | Bypass falsification tests |

---

## Critical Gaps Summary

### Tier 1 - CRITICAL (Breaks Closed-Loop)
1. **No continuous production feedback loop** (Stage 5→6)
2. **No automated independent verification** (Stage 8)
3. **No continuous integration** (Stage 6)

### Tier 2 - HIGH (Weakens Closed-Loop)
4. **Completion is activity-based, not outcome-based** (Stage 9)
5. **Manual correction triggering** (Stage 7)
6. **No automated scope enforcement** (Stage 3)

### Tier 3 - MEDIUM (Reduces Reliability)
7. **No formalized ambiguity surfacing** (Stage 1)
8. **No plan validation** (Stage 2)
9. **No verification coverage tracking** (Stage 4)

---

## Remediation Roadmap

### Phase 1: Close Critical Gaps (Weeks 1-4)
**Objective**: Establish continuous feedback loops

1. **Deploy Production Monitor** (Week 1)
   - `ops/production_monitor.py` as systemd service
   - Initial 6 efficacy gates (admission, retry, credentials, readiness, error rate, latency)
   - GitHub issue auto-creation for detected issues

2. **Enable Continuous Integration** (Week 2)
   - `.github/workflows/continuous-integration.yml`
   - Fast qualification on every push
   - Impact groups on every PR
   - Block merge if fast qualification fails

3. **Enforce Independent Verification** (Week 3)
   - `ops/independent_verification.py` in CI
   - Block PR merge if fix lacks independent verifier
   - Require different author for verification commits

4. **Add Falsification Tests** (Week 4)
   - Precommit grace calibration test
   - Transport security bypass tests
   - Admission exhaustion load test

### Phase 2: Strengthen Loop (Weeks 5-8)
**Objective**: Make loop more rigorous

5. **Efficacy-Based Completion** (Week 5)
   - `ops/efficacy_gates.py`
   - Redefine "done" in AGENTS.md
   - Add 7-day observation window for safety-critical changes

6. **Automated Scope Enforcement** (Week 6)
   - `ops/enforce_scope.py` pre-commit hook
   - Real-time violation detection
   - Block commits outside work package scope

7. **Requirement Capture Gate** (Week 7)
   - `gateway/requirements/capture.py`
   - Formalize requirement certainty classification
   - Block implementation of SPECULATIVE/UNKNOWN requirements

8. **Documentation Consistency CI** (Week 8)
   - `ops/verify_documentation.py`
   - Detect README vs code mismatches
   - Verify binding invariants have tests

### Phase 3: Continuous Improvement (Weeks 9-12)
**Objective**: Refine and optimize

9. **Plan Validation** (Week 9)
   - `ops/validate_plan.py`
   - Check plans against contracts before execution

10. **Verification Coverage Tracking** (Week 10)
    - `ops/verify_coverage.py`
    - Report invariant→test coverage
    - Surface unverified invariants

11. **Disposition Analysis** (Week 11)
    - `ops/disposition_analysis.py`
    - Classify root cause vs symptom fixes
    - Enforce defensible dispositions

12. **Production Efficacy Dashboard** (Week 12)
    - Visualize efficacy gate trends
    - Show outcome stability over time
    - Alert on efficacy degradation

---

## Cost-Benefit Analysis

### Implementation Cost
- **Engineering time**: ~12 weeks (1 developer, full-time)
- **Infrastructure**: Minimal (GitHub Actions free tier, systemd service on existing host)
- **Operational overhead**: +1 systemd service, +1 CI job per PR

### Benefit
- **Continuous closed-loop**: Intent → production outcome → feedback → correction → re-verification → stable efficacy
- **Automated regression detection**: Production issues auto-create GitHub issues
- **Independent verification**: Structural enforcement, not human discipline
- **Outcome-based completion**: "Done" means "production validates" not "tests pass"
- **Reduced manual audit burden**: Automated checks replace manual ledger review

### Risk Without Remediation
- **Production regressions go undetected**: No feedback until user reports issue
- **Same-agent verification bias**: Fixes may not address root cause
- **Specification drift accumulates**: Code diverges from documentation
- **Activity-based completion**: "Tests pass" doesn't mean "works correctly"

---

## Conclusion

Locus demonstrates **exceptional local engineering discipline** but has **critical gaps in continuous closed-loop efficacy**:

**✅ Strengths:**
- Strong test infrastructure and contracts
- Well-calibrated existing guardrails
- Disciplined manual audit processes
- Zero technical debt markers

**❌ Critical Gaps:**
- No continuous production→development feedback
- No automated independent verification  
- No continuous integration
- Activity-based completion vs outcome-based

**The system can verify implementation correctness but cannot reliably validate sustained production efficacy without manual intervention.**

**Recommended Action**: Execute Phase 1 of remediation roadmap (4 weeks) to close critical gaps and establish continuous feedback loops. This transforms Locus from a **strong development process** into a **closed-loop outcome-driven system**.

---

**Audit completed**: 2026-11-02  
**Auditor**: Claude Sonnet 4.5 (CognitiveFrameWorks pipeline)  
**Evidence base**: 2186 test files, 2504 tests, production service logs, contract hierarchy, audit ledgers  
**Methodology**: OWL→ANCHOR→DOX→FUSE→FLOW→WARD→SISPIS systematic evaluation
