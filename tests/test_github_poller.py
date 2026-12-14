"""Unit tests for the Stage 1 poller. Run with:  python -m unittest -v"""

import unittest

from ingestion.github_poller import TEXT_EVENTS, extract_text, to_record


def make_event(event_type, payload, event_id="1"):
    return {
        "id": event_id,
        "type": event_type,
        "actor": {"login": "octocat"},
        "repo": {"name": "facebook/react"},
        "created_at": "2026-12-03T13:45:10Z",
        "payload": payload,
    }


class ExtractTextTests(unittest.TestCase):
    def test_issue_uses_title_and_body(self):
        event = make_event("IssuesEvent", {
            "action": "opened",
            "issue": {"title": "Login fails", "body": "after v5.2"},
        })
        self.assertEqual(extract_text(event), "Login fails after v5.2")

    def test_issue_with_empty_body(self):
        event = make_event("IssuesEvent", {"issue": {"title": "Crash", "body": None}})
        self.assertEqual(extract_text(event).strip(), "Crash")

    def test_comment_uses_comment_body(self):
        event = make_event("IssueCommentEvent", {"comment": {"body": "Same here"}})
        self.assertEqual(extract_text(event), "Same here")

    def test_pull_request_uses_title_and_body(self):
        event = make_event("PullRequestEvent", {
            "pull_request": {"title": "Fix login", "body": "Closes #1"},
        })
        self.assertEqual(extract_text(event), "Fix login Closes #1")

    def test_other_event_types_have_no_text(self):
        event = make_event("WatchEvent", {"action": "started"})
        self.assertEqual(extract_text(event), "")
        self.assertNotIn("WatchEvent", TEXT_EVENTS)


class ToRecordTests(unittest.TestCase):
    def test_record_shape_and_whitespace_cleanup(self):
        event = make_event("IssuesEvent", {
            "action": "opened",
            "issue": {"title": "Login   fails", "body": "on\n\nSafari"},
        }, event_id="42")
        record = to_record(event)
        self.assertEqual(record, {
            "event_id": "42",
            "event_type": "IssuesEvent",
            "action": "opened",
            "repo_name": "facebook/react",
            "actor_login": "octocat",
            "created_at": "2026-12-03T13:45:10Z",
            "text": "Login fails on Safari",
        })

    def test_long_text_is_capped(self):
        event = make_event("IssueCommentEvent", {"comment": {"body": "x" * 5000}})
        self.assertEqual(len(to_record(event)["text"]), 2000)


if __name__ == "__main__":
    unittest.main()
