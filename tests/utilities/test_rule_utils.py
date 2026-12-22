# pylint: disable=too-few-public-methods
"""Tests for utilities.rule_utils."""

import uuid
from unittest.mock import MagicMock, patch

from models.rule_models import RuleUpdateRequest
from utilities.rule_utils import update_rule_in_db


class TestUpdateRuleInDb:
    """Tests for update_rule_in_db."""

    def test_builds_set_clause_from_allowed_fields(self):
        """Verify only allowed fields are set and values travel as bind parameters."""
        rule_id, project_id, collection_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        data = RuleUpdateRequest(name="n", enabled=False)
        session = MagicMock()

        with (
            patch("utilities.rule_utils.check_rule_exists"),
            patch("utilities.rule_utils.session", session),
        ):
            update_rule_in_db(rule_id, project_id, collection_id, data)

        query, params = session.execute.call_args.args
        assert "SET name=%s, enabled=%s WHERE" in query
        assert params == ("n", False, project_id, collection_id, rule_id)
