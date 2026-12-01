import json
import tempfile
import unittest
from pathlib import Path

from starling.history import conversation_page, encoded_project_dir, list_history


class HistoryTests(unittest.TestCase):
    def test_lists_only_top_level_uuid_transcripts_with_summary(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workdir = root / "workspaces" / "project"
            workdir.mkdir(parents=True)
            claude_projects = root / "claude-projects"
            project_dir = encoded_project_dir(claude_projects, workdir)
            project_dir.mkdir(parents=True)
            session_id = "123e4567-e89b-42d3-a456-426614174000"
            transcript = project_dir / f"{session_id}.jsonl"
            transcript.write_text(
                json.dumps(
                    {"type": "user", "message": {"content": "Build the feature"}}
                )
                + "\n",
                encoding="utf-8",
            )
            (project_dir / "not-a-session.jsonl").write_text("{}\n")
            nested = project_dir / session_id / "subagents"
            nested.mkdir(parents=True)
            (nested / "agent.jsonl").write_text("{}\n")

            history = list_history(claude_projects, workdir)
            self.assertEqual(len(history), 1)
            self.assertEqual(history[0].session_id, session_id)
            self.assertEqual(history[0].summary, "Build the feature")

    def test_history_summary_strips_internal_wrapper_but_keeps_owner_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workdir = root / "workspaces" / "project"
            workdir.mkdir(parents=True)
            claude_projects = root / "claude-projects"
            project_dir = encoded_project_dir(claude_projects, workdir)
            project_dir.mkdir(parents=True)
            transcript = (
                project_dir / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            )
            transcript.write_text(
                json.dumps(
                    {
                        "type": "user",
                        "message": {
                            "content": (
                                "<system-reminder>internal noise</system-reminder>\n"
                                "Продолжи работу над тарифами"
                            )
                        },
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            history = list_history(claude_projects, workdir)

            self.assertEqual(history[0].summary, "Продолжи работу над тарифами")

    def test_conversation_pages_hide_tools_and_page_backwards(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            transcript = Path(directory) / "session.jsonl"
            events = [
                {"type": "user", "message": {"content": "First"}},
                {
                    "type": "assistant",
                    "message": {
                        "content": [
                            {"type": "text", "text": "One"},
                            {"type": "tool_use", "name": "Read"},
                        ]
                    },
                },
                {
                    "type": "user",
                    "message": {
                        "content": [{"type": "tool_result", "content": "secret"}]
                    },
                },
                {"type": "user", "message": {"content": "Second"}},
                {"type": "assistant", "message": {"content": "Two"}},
            ]
            transcript.write_text(
                "\n".join(json.dumps(event) for event in events) + "\n",
                encoding="utf-8",
            )
            latest = conversation_page(transcript, page=0, page_size=2)
            self.assertEqual([entry.text for entry in latest.entries], ["Second", "Two"])
            self.assertTrue(latest.has_older)
            older = conversation_page(transcript, page=1, page_size=2)
            self.assertEqual([entry.text for entry in older.entries], ["First", "One"])
            self.assertTrue(older.has_newer)

    def test_full_history_mentions_tools_without_leaking_result(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            transcript = Path(directory) / "session.jsonl"
            transcript.write_text(
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {
                            "content": [{"type": "tool_use", "name": "Bash"}]
                        },
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            page = conversation_page(transcript, full=True)
            self.assertEqual(page.entries[0].text, "[инструмент: Bash]")

    def test_internal_wrapper_is_removed_but_user_prompt_survives(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            transcript = Path(directory) / "session.jsonl"
            transcript.write_text(
                json.dumps(
                    {
                        "type": "user",
                        "message": {
                            "content": "<system-reminder>internal</system-reminder>\nDo the work"
                        },
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            page = conversation_page(transcript)
            self.assertEqual(page.entries[0].text, "Do the work")


if __name__ == "__main__":
    unittest.main()
