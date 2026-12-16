"""Offline verdicts and reports for benchmark results validated by a trusted caller."""
from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from fractions import Fraction
from html import escape
from statistics import median

REPORT_THRESHOLD = Fraction(1, 10)
BLOCK_THRESHOLD = Fraction(3, 10)
FULL_SHA = re.compile(r"[0-9a-f]{40}")
REPORTED_STATUSES = frozenset({"WARN", "FAIL", "WAIVED"})

MetricValue = int | float | str


@dataclass(frozen=True)
class ComparisonId:
    baseline_sha: str
    candidate_sha: str
    scenario: str
    metric: str
    protocol: str


@dataclass(frozen=True)
class Waiver:
    comparison: ComparisonId
    reason: str


@dataclass(frozen=True)
class Decision:
    # Fraction keeps exact threshold decisions separate from report rounding.
    regression: Fraction
    status: str
    waiver_reason: str | None = None


@dataclass(frozen=True)
class MetricSpec:
    comparison: ComparisonId
    lower_is_better: bool
    required_pairs: int


@dataclass(frozen=True)
class MetricEvidence:
    """Values extracted only after identity, work, schema and process checks."""

    baseline_protocol: str
    candidate_protocol: str
    pairs: Sequence[tuple[MetricValue, MetricValue]]


@dataclass(frozen=True)
class InvalidEvidence:
    reason: str


@dataclass(frozen=True)
class ProtocolMigration:
    comparison: ComparisonId
    previous_protocol: str
    reason: str


def _positive_number(value: MetricValue) -> Fraction:
    if type(value) not in (int, float, str):
        raise ValueError("a metric must be a finite positive number")
    try:
        number = Fraction(str(value))
    except (ValueError, ZeroDivisionError) as error:
        raise ValueError("a metric must be a finite positive number") from error
    if number <= 0:
        raise ValueError("a metric must be a finite positive number")
    return number


def _pair_values(pairs):
    if not pairs:
        raise ValueError("no measured pairs")
    if any(not isinstance(pair, (list, tuple)) or len(pair) != 2 for pair in pairs):
        raise ValueError("each measured pair must contain baseline and candidate values")
    return [(_positive_number(before), _positive_number(after)) for before, after in pairs]


def _decide(comparison, values, lower_is_better, waiver):
    direction = 1 if lower_is_better else -1
    regression = median(direction * (after - before) / before for before, after in values)
    if regression > BLOCK_THRESHOLD:
        if waiver is not None and waiver.comparison == comparison and waiver.reason.strip():
            return Decision(regression, "WAIVED", waiver.reason)
        return Decision(regression, "FAIL")
    if regression > REPORT_THRESHOLD:
        return Decision(regression, "WARN")
    return Decision(regression, "PASS")


def _evaluate_item(spec, evidence, waiver, migrations, noise_reason):
    item = dict(asdict(spec.comparison), status="INVALID", pairs=0, required_pairs=spec.required_pairs,
                regression=None, baseline_median=None, candidate_median=None, reason=None)
    if evidence is None:
        item["reason"] = "missing required evidence"
        return item
    if isinstance(evidence, InvalidEvidence):
        item["reason"] = evidence.reason.strip() or "invalid measurement"
        return item
    if not isinstance(evidence.pairs, (tuple, list)):
        item["reason"] = "invalid paired evidence"
        return item
    item["pairs"] = len(evidence.pairs)
    if item["pairs"] != spec.required_pairs:
        item["reason"] = "pair count differs from the frozen budget"
        return item
    try:
        values = _pair_values(evidence.pairs)
    except (TypeError, ValueError) as error:
        item["reason"] = str(error)
        return item
    expected_protocol = spec.comparison.protocol
    if evidence.candidate_protocol != expected_protocol:
        item["reason"] = "candidate measurement protocol does not match the plan"
        return item
    if evidence.baseline_protocol != expected_protocol:
        migration = migrations.get((spec.comparison, evidence.baseline_protocol))
        if migration is None:
            item["reason"] = "baseline measurement protocol does not match the plan"
        elif noise_reason:
            item.update(status="INCONCLUSIVE", reason=noise_reason)
        else:
            item.update(status="NOT_COMPARABLE", reason=migration.reason,
                        previous_protocol=migration.previous_protocol)
        return item
    item["baseline_median"] = str(median(before for before, _ in values))
    item["candidate_median"] = str(median(after for _, after in values))
    if noise_reason:
        item.update(status="INCONCLUSIVE", reason=noise_reason)
        return item
    decision = _decide(spec.comparison, values, spec.lower_is_better, waiver)
    item.update(status=decision.status, regression=str(decision.regression), reason=decision.waiver_reason)
    return item


def evaluate_run(
    tier: str,
    plan: Sequence[MetricSpec],
    evidence: Mapping[ComparisonId, MetricEvidence | InvalidEvidence],
    *,
    waivers: Sequence[Waiver] = (),
    migrations: Sequence[ProtocolMigration] = (),
    inconclusive: Mapping[ComparisonId, str] | None = None,
) -> dict:
    """Aggregate one version pair. The plan, exceptions and noise decisions are trusted inputs.

    This function neither ingests artifacts nor authenticates approvals. The
    caller reports failed measurements as InvalidEvidence and decides whether
    calibrated noise makes a completed sample budget inconclusive.
    """
    if tier not in ("fast", "release") or not plan:
        raise ValueError("expected a nonempty fast or release plan")
    keys = {spec.comparison for spec in plan}
    versions = {(key.baseline_sha, key.candidate_sha) for key in keys}
    if len(keys) != len(plan) or len(versions) != 1:
        raise ValueError("the plan must name one version pair and unique metrics")
    baseline, candidate = next(iter(versions))
    if not FULL_SHA.fullmatch(baseline) or not FULL_SHA.fullmatch(candidate) or baseline == candidate:
        raise ValueError("qualification requires two distinct full commit SHAs")
    for spec in plan:
        if (type(spec.required_pairs) is not int or spec.required_pairs <= 0
                or type(spec.lower_is_better) is not bool
                or not all(part.strip() for part in (spec.comparison.scenario, spec.comparison.metric,
                                                    spec.comparison.protocol))):
            raise ValueError("invalid metric specification")
    if evidence.keys() - keys:
        raise ValueError("evidence contains metrics outside the plan")

    # Nonmatching exceptions (including ones for old SHAs) never change a result.
    waiver_by_key = {waiver.comparison: waiver for waiver in waivers if waiver.reason.strip()}
    migration_by_key = {}
    for migration in migrations:
        if (migration.comparison not in keys or not migration.reason.strip()
                or not migration.previous_protocol.strip()):
            continue
        transition = (migration.comparison, migration.previous_protocol)
        previous = migration_by_key.setdefault(transition, migration)
        if migration != previous:
            raise ValueError("conflicting approvals for the same protocol transition")
    noise_by_key = inconclusive if inconclusive is not None else {}
    if noise_by_key.keys() - keys or any(not reason.strip() for reason in noise_by_key.values()):
        raise ValueError("noise decisions must name a planned metric and a reason")

    items = [_evaluate_item(spec, evidence.get(spec.comparison), waiver_by_key.get(spec.comparison),
                            migration_by_key, noise_by_key.get(spec.comparison))
             for spec in plan]
    statuses = {item["status"] for item in items}
    verdict = next(status for status in ("INVALID", "FAIL", "INCONCLUSIVE", "WARN", "WAIVED",
                                        "NOT_COMPARABLE", "PASS") if status in statuses)
    return {
        "schema": "bbt-infra/performance-verdict-v1",
        "tier": tier,
        "baseline_sha": baseline,
        "candidate_sha": candidate,
        "verdict": verdict,
        "blocked": bool(statuses & {"INVALID", "FAIL"} or (tier == "release" and "INCONCLUSIVE" in statuses)),
        "report_required": bool(statuses & REPORTED_STATUSES),
        "items": items,
    }


def _display_percent(ratio):
    if ratio is None:
        return "—"
    points = round(Fraction(ratio) * 10000)
    whole, fraction = divmod(abs(points), 100)
    sign = "-" if points < 0 else ""
    return f"{sign}{whole}.{fraction:02d}%"


def _table_cell(text):
    literal = str(text).replace("\r", " ").replace("\n", " ")
    return escape(literal).translate({ord(char): f"&#{ord(char)};" for char in "|[]()*_`\\!~@"})


def render_markdown(report: dict, *, alerts_only: bool = False) -> str:
    """Render one shared report; alerts-only keeps exactly the email-triggering items."""
    lines = [
        f'## Performance: {report["verdict"]} ({report["tier"]})',
        "",
        f'Baseline `{report["baseline_sha"]}` → candidate `{report["candidate_sha"]}`.',
        "",
        "| Scenario | Metric | Protocol | Pairs | Baseline median | Candidate median | Regression | Status | Reason |",
        "|---|---|---|---:|---:|---:|---:|---|---|",
    ]
    for item in report["items"]:
        if alerts_only and item["status"] not in REPORTED_STATUSES:
            continue
        protocol = item["protocol"]
        if "previous_protocol" in item:
            protocol = f'{item["previous_protocol"]} → {protocol}'
        fields = (item["scenario"], item["metric"], protocol, f'{item["pairs"]}/{item["required_pairs"]}',
                  item["baseline_median"] or "—", item["candidate_median"] or "—",
                  _display_percent(item["regression"]), item["status"], item["reason"] or "—")
        lines.append("| " + " | ".join(_table_cell(field) for field in fields) + " |")
    lines.extend(("", "Positive percentages indicate regression; display rounding does not affect decisions."))
    return "\n".join(lines) + "\n"
