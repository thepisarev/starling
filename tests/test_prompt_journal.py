"""Exact UserPromptSubmit evidence; no Claude or live bridge state."""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
from bridge_paths import bridge_script
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from test_hook_session_id import load_hook

HOOK = bridge_script("libexec/starling-hook")


class PromptJournalTests(unittest.TestCase):
    def setUp(self):
        # A real delivery window starts before its hook process is invoked.
        # Include module startup even when imports take more than 100 ms.
        paste_wall, paste_mono = time.time(), time.monotonic_ns()
        self.hook = load_hook()
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve() / 'state'
        self.env = patch.dict(os.environ, {'STARLING_STATE_DIR': str(self.root)})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.window = dict(paste_wall=paste_wall, paste_mono=paste_mono,
                           enter_wall=time.time(), enter_mono=time.monotonic_ns(),
                           until_wall=time.time()+6, until_mono=time.monotonic_ns()+6_000_000_000)
        self.session = 's-exact'
        self.journal = self.root / 'sessions/deliveries' / self.session / 'prompts.jsonl'

    def claim(self, *args):
        return self.hook.claim_prompt(*args, self.window)

    def submit(self, text, claude='claude-1'):
        with patch.object(self.hook, 'current_starling_id', return_value=self.session), patch.object(self.hook, 'host_pre_dispatch', return_value=True):
            self.hook.dispatch({'hook_event_name': 'UserPromptSubmit', 'session_id': claude, 'prompt': text})

    def rows(self):
        return [json.loads(line) for line in self.journal.read_text().splitlines()]

    def test_cli_normalizes_only_known_removed_characters(self):
        value = ' 1. ❤️\u2063\nlong ' + 'x' * 10000 + '\n\t '
        result = subprocess.run([sys.executable, str(HOOK), '--prompt-digest'], input=value, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        expected = hashlib.sha256(value.replace('\ufe0f', '').replace('\u2063', '').encode()).hexdigest()
        self.assertEqual(json.loads(result.stdout), {'protocol': 'starling-prompts-v2', 'prompt_sha256': expected, 'transport_sha256': expected})

    def test_submit_precedes_host_callback_and_stores_no_text(self):
        self.submit('secret text ❤️')
        row, = self.rows()
        self.assertEqual(row['seq'], 1)
        self.assertEqual(row['claude_session_id'], 'claude-1')
        self.assertEqual(row['prompt_sha256'], hashlib.sha256('secret text ❤'.encode()).hexdigest())
        self.assertNotIn('secret', self.journal.read_text())
        self.assertEqual(self.journal.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.journal.parent.stat().st_mode & 0o777, 0o700)

    def test_live_wrapper_preserves_content_whitespace(self):
        self.submit('\n\n<pasted_content id="7">\n 1. ❤️\nlong\n</pasted_content id="7">\n')
        self.assertEqual(self.rows()[0]['content_sha256'], hashlib.sha256(' 1. ❤\nlong'.encode()).hexdigest())

    def test_only_one_complete_live_wrapper_gets_content_digest(self):
        for value in ('<pasted_content id="1">x</pasted_content>', '\n\n<pasted_content id="1">\nx\n</pasted_content id="2">\n', '\n\n<pasted_content id="1">\nx\n</pasted_content id="1">\nextra', '\n\n<pasted_content id="1">\nx\n</pasted_content id="1">\n\n\n<pasted_content id="2">\ny\n</pasted_content id="2">\n'):
            self.submit(value)
            self.assertIsNone(self.rows()[-1].get('content_sha256'))

    def test_non_starling_does_not_write(self):
        self.session = None
        self.submit('hello')
        self.assertFalse(self.journal.exists())

    def test_rotation_keeps_monotonic_seq(self):
        with patch.object(self.hook, 'PROMPT_JOURNAL_LIMIT', 3):
            for i in range(8):
                self.submit(str(i))
        self.assertEqual([r['seq'] for r in self.rows()], [6, 7, 8])

    def test_failure_is_private_and_does_not_skip_other_hook_work(self):
        self.root.mkdir()
        (self.root / 'sessions').symlink_to(self.root, target_is_directory=True)
        err = io.StringIO()
        with contextlib.redirect_stderr(err), patch.object(self.hook, 'host_pre_dispatch', return_value=True) as reminder, patch.object(self.hook, 'current_starling_id', return_value=self.session):
            self.hook.dispatch({'hook_event_name': 'UserPromptSubmit', 'session_id': 'c', 'prompt': 'do not disclose'})
        reminder.assert_called_once()
        self.assertIn('prompt journal unavailable', err.getvalue())
        self.assertNotIn('do not disclose', err.getvalue())
        self.assertFalse((self.root / 'deliveries').exists())

    def test_symlink_journal_and_lock_are_refused_without_touching_target(self):
        for name in ('prompts.jsonl', 'prompts.lock'):
            with self.subTest(name=name):
                self.journal.parent.mkdir(parents=True, exist_ok=True)
                target = self.root / ('outside-' + name)
                target.write_text('keep')
                path = self.journal.parent / name
                if path.exists(): path.unlink()
                path.symlink_to(target)
                err = io.StringIO()
                with contextlib.redirect_stderr(err): self.submit('private')
                self.assertIn('prompt journal unavailable', err.getvalue())
                self.assertEqual(target.read_text(), 'keep')
                path.unlink()

    def test_baseline_digest_and_single_use_ignore_registry_process_identity(self):
        self.submit('same')
        base = self.hook.prompt_journal_base(self.session)
        digest = hashlib.sha256(b'same').hexdigest()
        self.assertEqual(self.claim(self.session, 'a'*64, base, 'claude-1', digest), {})
        self.submit('other')
        self.submit('same', 'other-session')
        ack = self.claim(self.session, 'a'*64, base, 'claude-1', digest)
        self.assertEqual(ack, {'ack_source': 'UserPromptSubmit', 'ack_seq': 3})
        self.assertEqual(self.claim(self.session, 'b'*64, base, 'claude-1', digest), {})
        self.assertEqual(self.claim(self.session, 'a'*64, base, 'claude-1', digest), ack)

    def test_corrupt_journal_never_resets_sequence(self):
        self.submit('a')
        self.journal.write_text('{broken\n')
        err = io.StringIO()
        with contextlib.redirect_stderr(err): self.submit('b')
        self.assertIn('prompt journal unavailable', err.getvalue())
        self.assertEqual(self.journal.read_text(), '{broken\n')

    def test_concurrent_hook_writers_have_unique_sequences(self):
        code = f"import runpy; runpy.run_path({str(HOOK)!r})['acknowledge_delivery']({{'session_id':'c','prompt':'same'}}, {self.session!r})"
        children = [subprocess.Popen([sys.executable, '-c', code], stdout=subprocess.PIPE, stderr=subprocess.PIPE) for _ in range(12)]
        for child in children:
            out, err = child.communicate(timeout=10)
            self.assertEqual(child.returncode, 0, err)
            self.assertEqual(out, b'')
        self.assertEqual([row['seq'] for row in self.rows()], list(range(1, 13)))

    def test_cli_preserves_crlf_and_all_unrelated_unicode(self):
        text = ' \r\n❤️\u2063\ufe00\ufe0e\ufe0f x\t\r\n\n'
        result = subprocess.run([sys.executable, str(HOOK), '--prompt-digest'], input=text.encode(), capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['prompt_sha256'], hashlib.sha256(' \r\n❤ x\t\r\n\n'.encode()).hexdigest())

    def test_cli_invalid_utf8_returns_failure_without_payload(self):
        result = subprocess.run([sys.executable, str(HOOK), '--prompt-digest'], input=b'private-secret\xff', capture_output=True)
        self.assertEqual(result.returncode, 65)
        self.assertEqual(result.stdout, b'')
        self.assertNotIn(b'private-secret', result.stderr)

    def test_symlink_in_state_ancestor_is_refused(self):
        target = self.root.parent / 'actual'
        target.mkdir()
        link = self.root.parent / 'alias'
        link.symlink_to(target, target_is_directory=True)
        err = io.StringIO()
        with patch.dict(os.environ, {'STARLING_STATE_DIR': str(link / 'state')}), contextlib.redirect_stderr(err):
            self.submit('private')
        self.assertIn('prompt journal unavailable', err.getvalue())
        self.assertFalse((target / 'state').exists())

    def test_io_failure_keeps_previous_journal_and_other_hook_functions(self):
        self.submit('first')
        old = self.journal.read_bytes()
        err = io.StringIO()
        with patch.object(self.hook.os, 'replace', side_effect=OSError('private prompt')), contextlib.redirect_stderr(err), patch.object(self.hook, 'current_starling_id', return_value=self.session), patch.object(self.hook, 'host_pre_dispatch', return_value=True) as reminder:
            self.hook.dispatch({'hook_event_name': 'UserPromptSubmit', 'session_id':'c', 'prompt':'private prompt'})
        reminder.assert_called_once()
        self.assertEqual(self.journal.read_bytes(), old)
        self.assertNotIn('private prompt', err.getvalue())
        self.assertEqual(list(self.journal.parent.glob('.prompts-*')), [])

    def test_failed_claim_directory_sync_must_succeed_before_retry_ack(self):
        import stat
        self.submit('accepted prompt')
        digest = hashlib.sha256(b'accepted prompt').hexdigest()
        fsync = os.fsync
        def fail_directory(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError('directory sync failed')
            fsync(fd)
        with patch.object(self.hook.os, 'fsync', side_effect=fail_directory):
            with self.assertRaises(OSError):
                self.claim(self.session, 'a'*64, 0, 'claude-1', digest)
            with self.assertRaises(OSError):
                self.claim(self.session, 'a'*64, 0, 'claude-1', digest)
        self.assertEqual(self.claim(self.session, 'a'*64, 0, 'claude-1', digest),
                         {'ack_source': 'UserPromptSubmit', 'ack_seq': 1})

    def test_print_process_never_records_prompt(self):
        with patch.object(self.hook, 'in_print_mode', return_value=True):
            self.submit('nested noninteractive prompt')
        self.assertFalse(self.journal.exists())

    def test_claim_requires_paste_and_bounded_enter_window_on_monotonic_clock(self):
        self.submit('owned')
        row = self.rows()[0]
        window = {'paste_wall': row['time'] - .2, 'paste_mono': row['monotonic_ns'] - 200_000_000,
                  'enter_wall': row['time'] - .1, 'enter_mono': row['monotonic_ns'] - 100_000_000,
                  'until_wall': row['time'] + .1, 'until_mono': row['monotonic_ns'] + 100_000_000}
        digest = self.hook.prompt_digest('owned')
        for invalid in (None, {}, dict(window, paste_mono=row['monotonic_ns'] + 1),
                        dict(window, until_mono=row['monotonic_ns'] - 1)):
            with self.subTest(window=invalid):
                self.assertEqual(self.hook.claim_prompt(self.session, 'a'*64, 0, 'info', digest, invalid), {})
        self.assertEqual(self.hook.claim_prompt(self.session, 'a'*64, 0, 'info', digest, window),
                         {'ack_source': 'UserPromptSubmit', 'ack_seq': 1})

    def test_terminal_cr_normalization_preserves_trailing_whitespace(self):
        original = 'one\rtwo\r\nthree  \n'
        received = original.replace('\n', '\r').replace('\r', '\n')
        result = subprocess.run([sys.executable, str(HOOK), '--prompt-digest'],
                                input=original.encode(), capture_output=True, check=True)
        digest = json.loads(result.stdout)['transport_sha256']
        self.assertEqual(json.loads(result.stdout)['prompt_sha256'], self.hook.prompt_digest(original))
        self.assertEqual(digest, self.hook.prompt_digest(received))
        self.assertNotEqual(digest, self.hook.prompt_digest(received.rstrip()))
        self.assertNotEqual(self.hook.prompt_digest(original), self.hook.prompt_digest(received))

    def test_invocation_before_lock_wait_cannot_claim_a_later_same_prompt(self):
        # A delayed hook has already started, but waits behind another writer.
        invoked = time.monotonic_ns()
        original = self.hook.prompt_journal
        window = {}
        @contextlib.contextmanager
        def delayed(session):
            time.sleep(.03)
            now = time.monotonic_ns()
            window.update(paste_mono=now, enter_mono=now, until_mono=now+12_000_000_000,
                          paste_wall=time.time(), enter_wall=time.time(), until_wall=time.time()+12)
            with original(session) as value:
                yield value
        with patch.object(self.hook, 'prompt_journal', delayed):
            self.submit('same prompt')
        row, = self.rows()
        self.assertLessEqual(row['monotonic_ns'], invoked)
        self.assertEqual(self.hook.claim_prompt(self.session, 'a'*64, 0, 'info',
                         self.hook.prompt_digest('same prompt'), window), {})

    def test_wall_clock_jumps_do_not_change_monotonic_acceptance(self):
        row = dict(monotonic_ns=2_000_000_000, time=100.)
        for wall in (-100000., 100000.):
            with self.subTest(wall=wall):
                window = dict(paste_mono=1_000_000_000, enter_mono=1_000_000_000,
                              until_mono=13_000_000_000, paste_wall=wall,
                              enter_wall=wall, until_wall=wall+12)
                self.assertTrue(self.hook.prompt_in_window(row, window))
                self.assertFalse(self.hook.prompt_in_window(dict(row, monotonic_ns=14_000_000_000), window))
