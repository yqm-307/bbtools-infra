#!/usr/bin/env python3
"""Exercise the §3.2.4 / §4.4 trust boundary with real, disposable Git history."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from baseline import PerformanceBaseline, read_baseline


PROTOCOL = 'tcp-v2'
DOCUMENT = 'docs/performance.md'
HEADING = '## 生效基线'
HISTORY = '\n## 已审核记录\n\n| 已审核版本 | 结论 |\n|---|---|\n'


def marker(value):
    return f'<!-- bbt-performance-baseline: {value} -->\n'


def document(*records):
    return f'# 性能基线与历史\n\n{HEADING}\n\n' + ''.join(records) + HISTORY


class TrustedBaselineTests(unittest.TestCase):
    def setUp(self):
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory(prefix='bbt-baseline-')))
        self.repo = scratch / 'repo'
        self.repo.mkdir()
        # Apply to the resolver's Git subprocesses too. In particular, never inherit
        # a caller's GIT_DIR, GIT_WORK_TREE, GIT_INDEX_FILE, or object store.
        env = {key: value for key, value in os.environ.items() if not key.startswith('GIT_')}
        env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
                   GIT_AUTHOR_NAME='Fixture', GIT_AUTHOR_EMAIL='fixture@example.invalid',
                   GIT_COMMITTER_NAME='Fixture', GIT_COMMITTER_EMAIL='fixture@example.invalid')
        self.enterContext(patch.dict(os.environ, env, clear=True))
        self.git('init', '--quiet', '--template=', '--object-format=sha1', '-b', 'fixture')
        self.doc = self.repo / DOCUMENT
        self.doc.parent.mkdir()
        self.anchor = self.commit('baseline product revision')
        self.record = marker(f'{self.anchor} {PROTOCOL}')
        self.rules_doc = document(self.record)
        self.trusted = self.commit('approve baseline', self.rules_doc)
        self.expected = PerformanceBaseline(self.anchor, PROTOCOL)

    def git(self, *args):
        result = subprocess.run(['git', '-C', str(self.repo), *args], text=True,
                                encoding='utf-8', capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, f'git {args}: {result.stderr}')
        return result.stdout

    def commit(self, message, text=None):
        if text is not None:
            self.doc.write_text(text, encoding='utf-8')
            self.git('add', '--', DOCUMENT)
        self.git('commit', '--quiet', '--allow-empty', '-m', message)
        return self.git('rev-parse', 'HEAD').strip()

    def resolve(self, candidate, *, trusted=None):
        return read_baseline(self.repo, trusted_sha=self.trusted if trusted is None else trusted,
                             candidate_sha=candidate)

    def test_reads_trusted_sha_despite_candidate_and_dirty_worktree(self):
        changes = {
            'overwrite SHA': document(marker(f'{self.trusted} {PROTOCOL}')),
            'change protocol': document(marker(f'{self.anchor} tcp-v3')),
            'disable': document(marker('disabled')),
        }
        for label, text in changes.items():
            with self.subTest(change=label):
                candidate = self.commit(label, text)
                self.assertEqual(self.resolve(candidate), self.expected)
                dirty = document(marker(f'{self.anchor} local-only'))
                self.doc.write_text(dirty, encoding='utf-8')
                self.assertEqual(self.resolve(candidate), self.expected)
                self.assertEqual(self.doc.read_text(encoding='utf-8'), dirty)

    def test_append_to_trusted_history_does_not_change_selection(self):
        history = self.rules_doc + f'| `{self.trusted}` | 已审核，生效基线不变 |\n'
        # Even a marker-shaped line outside the effective section is not input.
        history += '\n```md\n' + marker('disabled') + '```\n'
        refreshed = self.commit('append history only', history)
        candidate = self.commit('candidate after history update')
        self.assertEqual(self.resolve(candidate), self.expected)
        self.assertEqual(self.resolve(candidate, trusted=refreshed), self.expected)

    def test_replace_ref_cannot_change_trusted_document(self):
        candidate = self.commit('replace the document with disabled', document(marker('disabled')))
        self.git('replace', self.trusted, candidate)
        # Verify the replace ref is active for ordinary Git reads in this fixture.
        self.assertIn(marker('disabled'), self.git('show', f'{self.trusted}:{DOCUMENT}'))
        self.assertEqual(self.resolve(candidate), self.expected)
        self.assertEqual(self.git('rev-parse', f'refs/replace/{self.trusted}').strip(), candidate)

    def test_candidate_cannot_supply_rules(self):
        candidate = self.commit('candidate with otherwise valid rules')
        self.assertEqual(self.resolve(candidate), self.expected)
        with self.assertRaisesRegex(ValueError, 'candidate.*trusted rules'):
            self.resolve(candidate, trusted=candidate)

    def test_candidate_cannot_be_its_own_baseline(self):
        # The candidate is an existing ancestor, so ancestry alone would accept it.
        self.assertEqual(self.resolve(self.commit('distinct candidate')), self.expected)
        with self.assertRaisesRegex(ValueError, 'candidate against itself'):
            self.resolve(self.anchor)

    def test_bad_effective_sections_do_not_qualify(self):
        cases = (
            ('malformed SHA', document(marker(f'{self.anchor[:12]} {PROTOCOL}')), 'valid.*record'),
            ('duplicate record', document(self.record, self.record), 'valid.*record'),
            ('no record', document(), 'valid.*record'),
            ('disabled', document(marker('disabled')), 'no effective.*baseline'),
            ('missing section', '# 性能基线与历史\n' + HISTORY + self.record, 'effective.*section'),
            ('duplicate section', self.rules_doc + f'\n{HEADING}\n\n' + self.record, 'effective.*section'),
        )
        for label, text, reason in cases:
            with self.subTest(document=label):
                trusted = self.commit(label, text)
                candidate = self.commit('candidate with valid rules', self.rules_doc)
                with self.assertRaisesRegex(ValueError, reason):
                    self.resolve(candidate, trusted=trusted)

    def test_missing_trusted_document_does_not_qualify(self):
        with self.assertRaisesRegex(ValueError, 'document is missing'):
            self.resolve(self.trusted, trusted=self.anchor)

    def test_named_refs_and_abbreviated_ids_do_not_qualify(self):
        candidate = self.commit('candidate')
        self.git('tag', 'rules-tag', self.trusted)
        cases = (
            ('trusted tag', 'rules-tag', candidate),
            ('trusted abbreviated', self.trusted[:12], candidate),
            ('candidate branch', self.trusted, 'fixture'),
            ('candidate HEAD', self.trusted, 'HEAD'),
            ('candidate abbreviated', self.trusted, candidate[:12]),
        )
        for label, trusted, proposed in cases:
            with self.subTest(ref=label):
                with self.assertRaisesRegex(ValueError, 'full commit SHAs'):
                    self.resolve(proposed, trusted=trusted)

    def test_existing_commit_outside_trusted_history_does_not_qualify(self):
        self.git('checkout', '--quiet', '--detach', self.anchor)
        unrelated = self.commit('revision on a different branch of history')
        self.git('checkout', '--quiet', 'fixture')
        trusted = self.commit('point outside trusted history', document(marker(f'{unrelated} {PROTOCOL}')))
        candidate = self.commit('candidate')
        with self.assertRaisesRegex(ValueError, 'not in the trusted commit history'):
            self.resolve(candidate, trusted=trusted)


if __name__ == '__main__':
    unittest.main()
