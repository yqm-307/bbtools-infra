#!/usr/bin/env python3
"""Offline verdict regressions for Release Qualification requirements 9 and 10."""
import json
import unittest
from dataclasses import replace
from fractions import Fraction
from html import unescape

from regression import (
    ComparisonId,
    InvalidEvidence,
    MetricEvidence,
    MetricSpec,
    ProtocolMigration,
    Waiver,
    evaluate_run,
    render_markdown,
)


BASELINE, CANDIDATE = 'a' * 40, 'b' * 40
PROTOCOL = 'tcp-v2'
WAIVER_REASON = 'Approved latency trade-off'


def metric(name='p99', *, lower=True, pairs=3):
    return MetricSpec(ComparisonId(BASELINE, CANDIDATE, 'loopback', name, PROTOCOL), lower, pairs)


def measured(*pairs, baseline=PROTOCOL, candidate=PROTOCOL):
    return MetricEvidence(baseline, candidate, pairs)


def markdown_rows(markdown):
    lines = [line for line in markdown.splitlines() if line.startswith('|')]
    return [[unescape(cell.strip()) for cell in line.split('|')[1:-1]] for line in lines[2:]]


class RegressionVerdicts(unittest.TestCase):
    def assert_verdict(self, report, status, *, blocked, alert):
        self.assertEqual((report['verdict'], report['blocked'], report['report_required']),
                         (status, blocked, alert))

    def assert_no_regression(self, report, status):
        item, = report['items']
        self.assertEqual(item['status'], status)
        self.assertIsNone(item['regression'])
        self.assertTrue(item['reason'])
        return item

    def test_exact_thresholds_and_consolidated_alert_in_both_tiers(self):
        cases = (
            ('at-report', 9000, '0.10', '10.00%', 'PASS'),
            ('above-report', 8999, '0.1001', '10.01%', 'WARN'),
            ('at-block', 7000, '0.30', '30.00%', 'WARN'),
            ('above-block', 6999, '0.3001', '30.01%', 'FAIL'),
        )
        plan = [metric(name, lower=False) for name, *_ in cases]
        evidence = {spec.comparison: measured(*[(10000, case[1])] * 3)
                    for spec, case in zip(plan, cases)}
        for tier in ('fast', 'release'):
            with self.subTest(tier=tier):
                report = evaluate_run(tier, plan, evidence)
                wire = json.loads(json.dumps(report, allow_nan=False))
                self.assertEqual(wire, report)
                self.assert_verdict(wire, 'FAIL', blocked=True, alert=True)
                self.assertEqual((wire['baseline_sha'], wire['candidate_sha'], wire['tier']),
                                 (BASELINE, CANDIDATE, tier))
                expected_rows = []
                self.assertEqual(len(wire['items']), len(cases))
                for item, spec, (_, after, ratio, percent, status) in zip(wire['items'], plan, cases):
                    key = spec.comparison
                    self.assertEqual((item['scenario'], item['metric'], item['protocol']),
                                     (key.scenario, key.metric, key.protocol))
                    self.assertEqual((item['pairs'], item['required_pairs'], item['status']), (3, 3, status))
                    self.assertEqual(Fraction(item['regression']), Fraction(ratio))
                    self.assertEqual(Fraction(item['baseline_median']), 10000)
                    self.assertEqual(Fraction(item['candidate_median']), after)
                    expected_rows.append([key.scenario, key.metric, key.protocol, '3/3',
                                          '10000', str(after), percent, status, '—'])
                summary = render_markdown(wire)
                self.assertIn(f'Performance: FAIL ({tier})', summary)
                self.assertIn(BASELINE, summary)
                self.assertIn(CANDIDATE, summary)
                self.assertEqual(markdown_rows(summary), expected_rows)
                self.assertEqual(markdown_rows(render_markdown(wire, alerts_only=True)), expected_rows[1:])

    def test_lower_is_better_uses_median_of_paired_ratios_without_netting(self):
        latency, throughput = metric(), metric('throughput', lower=False)
        evidence = {
            # Paired regressions are 40%, -80%, 50%; comparing the separate
            # medians (20 -> 15) would instead report a 25% improvement.
            latency.comparison: measured((100, 140), (20, 4), (10, 15)),
            throughput.comparison: measured((100, 200), (100, 200), (100, 200)),
        }
        report = evaluate_run('release', [latency, throughput], evidence)
        self.assert_verdict(report, 'FAIL', blocked=True, alert=True)
        p99, qps = report['items']
        self.assertEqual((p99['status'], Fraction(p99['regression'])), ('FAIL', Fraction('0.40')))
        self.assertEqual((Fraction(p99['baseline_median']), Fraction(p99['candidate_median'])), (20, 15))
        self.assertEqual((qps['status'], Fraction(qps['regression'])), ('PASS', -1))
        self.assertEqual([row[1] for row in markdown_rows(render_markdown(report, alerts_only=True))], ['p99'])

    def test_display_rounding_cannot_hide_a_threshold_crossing(self):
        spec = metric(pairs=1)
        for after, displayed, status, blocked in (('110.001', '10.00%', 'WARN', False),
                                                  ('130.001', '30.00%', 'FAIL', True)):
            with self.subTest(after=after):
                report = evaluate_run('fast', [spec], {spec.comparison: measured((100, after))})
                self.assert_verdict(report, status, blocked=blocked, alert=True)
                row, = markdown_rows(render_markdown(report, alerts_only=True))
                self.assertEqual(row[6:8], [displayed, status])

    def test_waiver_matches_only_one_regression_and_retains_magnitude(self):
        latency, cpu = metric(), metric('cpu')
        evidence = {spec.comparison: measured(*[(100, 140)] * 3) for spec in (latency, cpu)}
        approvals = [Waiver(latency.comparison, WAIVER_REASON)]
        report = evaluate_run('release', [latency, cpu], evidence, waivers=approvals)
        self.assert_verdict(report, 'FAIL', blocked=True, alert=True)
        waived, failure = report['items']
        self.assertEqual((waived['status'], waived['reason'], Fraction(waived['regression'])),
                         ('WAIVED', WAIVER_REASON, Fraction('0.40')))
        self.assertEqual(failure['status'], 'FAIL')
        self.assertEqual([row[6:] for row in markdown_rows(render_markdown(report, alerts_only=True))],
                         [['40.00%', 'WAIVED', WAIVER_REASON], ['40.00%', 'FAIL', '—']])
        waived_only = evaluate_run('release', [latency], {latency.comparison: evidence[latency.comparison]},
                                   waivers=approvals)
        self.assert_verdict(waived_only, 'WAIVED', blocked=False, alert=True)

    def test_nonmatching_and_blank_waivers_do_not_authorize(self):
        spec = metric()
        key = spec.comparison
        evidence = {key: measured(*[(100, 140)] * 3)}
        for field, value in (('baseline_sha', 'c' * 40), ('candidate_sha', 'd' * 40),
                             ('scenario', 'other-scenario'), ('metric', 'other-metric'),
                             ('protocol', 'tcp-v1'), ('reason', ' \t ')):
            with self.subTest(field=field):
                approval = Waiver(key, value) if field == 'reason' else Waiver(replace(key, **{field: value}),
                                                                               WAIVER_REASON)
                report = evaluate_run('release', [spec], evidence, waivers=[approval])
                self.assert_verdict(report, 'FAIL', blocked=True, alert=True)
                item, = report['items']
                self.assertEqual((item['status'], item['reason']), ('FAIL', None))

    def test_missing_failed_or_invalid_measurements_cannot_be_waived(self):
        spec = metric()
        key = spec.comparison
        wrong_work = 'work check failed: completion count differs'
        process_failure = 'benchmark process failed'
        cases = {
            'missing': {},
            'work failure': {key: InvalidEvidence(wrong_work)},
            'process failure': {key: InvalidEvidence(process_failure)},
            'too few pairs': {key: measured((100, 140), (100, 140))},
            'extra pairs': {key: measured(*[(100, 140)] * 4)},
            'nonpositive baseline': {key: measured((0, 140), (100, 140), (100, 140))},
            'nonpositive candidate': {key: measured((100, -1), (100, 140), (100, 140))},
            'nonfinite candidate': {key: measured((100, float('nan')), (100, 140), (100, 140))},
            'malformed pair': {key: measured((100,), (100, 140), (100, 140))},
            'wrong protocol': {key: measured(*[(100, 140)] * 3, candidate='tcp-v1')},
        }
        for label, evidence in cases.items():
            with self.subTest(label=label):
                report = evaluate_run('release', [spec], evidence, waivers=[Waiver(key, WAIVER_REASON)])
                self.assert_verdict(report, 'INVALID', blocked=True, alert=False)
                item = self.assert_no_regression(report, 'INVALID')
                self.assertNotEqual(item['reason'], WAIVER_REASON)
                if label in ('work failure', 'process failure'):
                    self.assertEqual(item['reason'], evidence[key].reason)
                row, = markdown_rows(render_markdown(report))
                self.assertEqual(row[6:], ['—', 'INVALID', item['reason']])

    def test_inconclusive_is_visible_in_fast_and_blocks_release(self):
        spec = metric()
        key = spec.comparison
        evidence = {key: measured((100, 160), (100, 60), (100, 140))}
        reason = 'Calibrated direction remains uncertain after the full pair budget'
        for tier, blocked in (('fast', False), ('release', True)):
            with self.subTest(tier=tier):
                report = evaluate_run(tier, [spec], evidence, inconclusive={key: reason},
                                      waivers=[Waiver(key, WAIVER_REASON)])
                self.assert_verdict(report, 'INCONCLUSIVE', blocked=blocked, alert=False)
                self.assertEqual(self.assert_no_regression(report, 'INCONCLUSIVE')['reason'], reason)
                row, = markdown_rows(render_markdown(report))
                self.assertEqual(row[6:], ['—', 'INCONCLUSIVE', reason])

    def test_protocol_migration_requires_exact_approval_and_valid_positive_pairs(self):
        spec = metric()
        key = spec.comparison
        old = 'tcp-v1'
        valid = {key: measured(*[(100, 400)] * 3, baseline=old)}
        approval = ProtocolMigration(key, old, 'New latency starts at planned arrival')
        report = evaluate_run('release', [spec], valid, migrations=[approval])
        self.assert_verdict(report, 'NOT_COMPARABLE', blocked=False, alert=False)
        item = self.assert_no_regression(report, 'NOT_COMPARABLE')
        self.assertEqual((item['previous_protocol'], item['protocol'], item['reason'], item['pairs']),
                         (old, PROTOCOL, approval.reason, 3))
        row, = markdown_rows(render_markdown(report))
        self.assertIn(old, row[2])
        self.assertIn(PROTOCOL, row[2])
        self.assertEqual(row[6:], ['—', 'NOT_COMPARABLE', approval.reason])

        for label, evidence, migrations in (
            ('no approval', valid, []),
            ('wrong previous protocol', valid, [replace(approval, previous_protocol='tcp-v0')]),
            ('no pairs', {key: measured(baseline=old)}, [approval]),
            ('nonpositive pair', {key: measured((100, 0), (100, 400), (100, 400), baseline=old)}, [approval]),
        ):
            with self.subTest(label=label):
                result = evaluate_run('release', [spec], evidence, migrations=migrations,
                                      waivers=[Waiver(key, WAIVER_REASON)])
                self.assert_verdict(result, 'INVALID', blocked=True, alert=False)
                self.assert_no_regression(result, 'INVALID')

        # An approval cannot waive a measurable regression, or cover another metric.
        cpu = metric('cpu')
        for label, plan, evidence, statuses in (
            ('comparable regression', [spec], {key: measured(*[(100, 400)] * 3)}, ['FAIL']),
            ('other metric regression', [spec, cpu], {**valid, cpu.comparison: measured(*[(100, 140)] * 3)},
             ['NOT_COMPARABLE', 'FAIL']),
        ):
            with self.subTest(label=label):
                result = evaluate_run('release', plan, evidence, migrations=[approval])
                self.assert_verdict(result, 'FAIL', blocked=True, alert=True)
                self.assertEqual([item['status'] for item in result['items']], statuses)

    def test_protocol_migration_approvals_match_old_protocol_in_either_order(self):
        spec = metric()
        key = spec.comparison
        first = ProtocolMigration(key, 'tcp-v0', 'Replaced legacy sampling')
        second = ProtocolMigration(key, 'tcp-v1', 'Changed latency origin')
        for matching, unrelated in ((first, second), (second, first)):
            evidence = {key: measured(*[(100, 400)] * 3, baseline=matching.previous_protocol)}
            for approvals in ((first, second), (second, first)):
                order = tuple(approval.previous_protocol for approval in approvals)
                with self.subTest(baseline=matching.previous_protocol, approval_order=order):
                    report = evaluate_run('release', [spec], evidence, migrations=approvals)
                    self.assert_verdict(report, 'NOT_COMPARABLE', blocked=False, alert=False)
                    item = self.assert_no_regression(report, 'NOT_COMPARABLE')
                    self.assertEqual((item['previous_protocol'], item['protocol'], item['reason']),
                                     (matching.previous_protocol, key.protocol, matching.reason))
            with self.subTest(baseline=matching.previous_protocol, unrelated_only=True):
                report = evaluate_run('release', [spec], evidence, migrations=[unrelated])
                self.assert_verdict(report, 'INVALID', blocked=True, alert=False)
                self.assert_no_regression(report, 'INVALID')

    def test_duplicate_protocol_migration_approval_must_have_same_reason(self):
        spec = metric()
        key = spec.comparison
        approval = ProtocolMigration(key, 'tcp-v1', 'Changed latency origin')
        evidence = {key: measured(*[(100, 400)] * 3, baseline=approval.previous_protocol)}
        single = evaluate_run('release', [spec], evidence, migrations=[approval])
        self.assert_verdict(single, 'NOT_COMPARABLE', blocked=False, alert=False)
        self.assertEqual(evaluate_run('release', [spec], evidence, migrations=[approval, replace(approval)]),
                         single)
        with self.assertRaises(ValueError):
            evaluate_run('release', [spec], evidence,
                         migrations=[approval, replace(approval, reason='Different approval reason')])

    def test_invalid_plan_is_rejected_before_a_verdict(self):
        spec = metric()
        same_commit = replace(spec, comparison=replace(spec.comparison, candidate_sha=BASELINE))
        for label, plan in (('duplicate identity', [spec, replace(spec, required_pairs=5)]),
                            ('same commit', [same_commit]),
                            ('zero pair budget', [replace(spec, required_pairs=0)])):
            with self.subTest(label=label), self.assertRaises(ValueError):
                evaluate_run('release', plan, {plan[0].comparison: measured(*[(100, 140)] * 3)},
                             waivers=[Waiver(plan[0].comparison, WAIVER_REASON)])


if __name__ == '__main__':
    unittest.main()
