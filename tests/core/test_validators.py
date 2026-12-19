"""Tests for core.validators module."""

import pytest

from core.exceptions import ValidationError
from core.validators import (
    contains_special_characters,
    cql_table,
    quote_cql_identifier,
    validate_cql_identifier,
)

# ──────────────────────────────────────────────────────────────────────────────
# validate_cql_identifier
# ──────────────────────────────────────────────────────────────────────────────


class TestValidateCqlIdentifier:
    """validate_cql_identifier accepts safe names and rejects unsafe ones."""

    def test_valid_alphanumeric(self):
        """Verify that alphanumeric identifiers are accepted."""
        assert validate_cql_identifier("my_table_1") == "my_table_1"

    def test_valid_hyphen(self):
        """Verify that identifiers with hyphens are accepted."""
        assert validate_cql_identifier("my-table") == "my-table"

    def test_valid_uppercase(self):
        """Verify that identifiers with uppercase letters are accepted."""
        assert validate_cql_identifier("MyTable") == "MyTable"

    def test_valid_pure_digits(self):
        """Verify that identifiers consisting only of digits are accepted."""
        assert validate_cql_identifier("123") == "123"

    def test_rejects_empty_string(self):
        """Verify that an empty string identifier raises a ValidationError."""
        with pytest.raises(ValidationError):
            validate_cql_identifier("")

    def test_rejects_whitespace_only(self):
        """Verify that a whitespace-only identifier raises a ValidationError."""
        with pytest.raises(ValidationError):
            validate_cql_identifier("   ")

    def test_rejects_semicolon(self):
        """Verify that an identifier containing a semicolon raises a ValidationError."""
        with pytest.raises(ValidationError):
            validate_cql_identifier("table; DROP")

    def test_rejects_single_quote(self):
        """Verify that an identifier containing a single quote raises a ValidationError."""
        with pytest.raises(ValidationError):
            validate_cql_identifier("table'name")

    def test_rejects_double_quote(self):
        """Verify that an identifier containing a double quote raises a ValidationError."""
        with pytest.raises(ValidationError):
            validate_cql_identifier('table"name')

    def test_rejects_space(self):
        """Verify that an identifier containing a space raises a ValidationError."""
        with pytest.raises(ValidationError):
            validate_cql_identifier("my table")

    def test_rejects_dot(self):
        """Verify that an identifier containing a dot raises a ValidationError."""
        with pytest.raises(ValidationError):
            validate_cql_identifier("keyspace.table")

    def test_rejects_dollar_sign(self):
        """Verify that an identifier containing a dollar sign raises a ValidationError."""
        with pytest.raises(ValidationError):
            validate_cql_identifier("price$field")

    def test_custom_label_in_error(self):
        """Verify that a custom label is included in the ValidationError message."""
        with pytest.raises(ValidationError, match="keyspace"):
            validate_cql_identifier("bad name", label="keyspace")


# ──────────────────────────────────────────────────────────────────────────────
# contains_special_characters
# ──────────────────────────────────────────────────────────────────────────────


class TestContainsSpecialCharacters:
    """contains_special_characters blocks $ and empty strings."""

    def test_empty_string_returns_true(self):
        """Verify that an empty string is considered to contain special characters."""
        assert contains_special_characters("") is True

    def test_whitespace_only_returns_true(self):
        """Verify that a whitespace-only string is considered to contain special characters."""
        assert contains_special_characters("   ") is True

    def test_dollar_sign_returns_true(self):
        """Verify that a string with a dollar sign is considered to have special characters."""
        assert contains_special_characters("price$amount") is True

    def test_plain_text_returns_false(self):
        """Verify that plain text is not considered to have special characters."""
        assert contains_special_characters("hello") is False

    def test_special_chars_allowed_by_default(self):
        """Verify that special characters are allowed by default."""
        # allow_special_chars=True means anything goes (except $)
        assert contains_special_characters("hello@world") is False

    def test_special_chars_disallowed(self):
        """Verify that special characters are correctly identified when disallowed."""
        assert (
            contains_special_characters(
                "hello@world",
                allow_special_chars=False,
            )
            is True
        )

    def test_underscores_allowed(self):
        """Verify that underscores are allowed when explicitly permitted."""
        assert (
            contains_special_characters(
                "hello_world",
                allow_special_chars=False,
                allow_underscores=True,
            )
            is False
        )

    def test_spaces_allowed(self):
        """Verify that spaces are allowed when explicitly permitted."""
        assert (
            contains_special_characters(
                "hello world",
                allow_special_chars=False,
                allow_spaces=True,
                allow_underscores=True,
            )
            is False
        )

    def test_spaces_disallowed(self):
        """Verify that spaces are correctly identified when disallowed."""
        assert (
            contains_special_characters(
                "hello world",
                allow_special_chars=False,
                allow_spaces=False,
                allow_underscores=True,
            )
            is True
        )


# ──────────────────────────────────────────────────────────────────────────────
# quote_cql_identifier
# ──────────────────────────────────────────────────────────────────────────────


class TestQuoteCqlIdentifier:
    """quote_cql_identifier double-quotes names and escapes embedded quotes."""

    def test_quotes_simple_name(self):
        """Verify a simple name is wrapped in double quotes."""
        assert quote_cql_identifier("my_column") == '"my_column"'

    def test_doubles_embedded_double_quotes(self):
        """Verify embedded double quotes are doubled inside the quotes."""
        assert quote_cql_identifier('a"b') == '"a""b"'

    def test_allows_spaces_and_punctuation(self):
        """Verify spaces and punctuation are kept inside the quoted identifier."""
        assert quote_cql_identifier("temp (°C)") == '"temp (°C)"'

    def test_rejects_empty_string(self):
        """Verify an empty name raises a ValidationError."""
        with pytest.raises(ValidationError):
            quote_cql_identifier("")

    def test_rejects_whitespace_only(self):
        """Verify a whitespace-only name raises a ValidationError."""
        with pytest.raises(ValidationError):
            quote_cql_identifier("   ")

    @pytest.mark.parametrize("name", ["a\x00b", "a\nb", "a\tb", "a\x1fb", "a\x7fb"])
    def test_rejects_control_characters(self, name):
        """Verify names containing control characters raise a ValidationError."""
        with pytest.raises(ValidationError):
            quote_cql_identifier(name)

    def test_custom_label_in_error(self):
        """Verify the custom label is included in the ValidationError message."""
        with pytest.raises(ValidationError, match="column"):
            quote_cql_identifier("", label="column")


# ──────────────────────────────────────────────────────────────────────────────
# cql_table
# ──────────────────────────────────────────────────────────────────────────────


class TestCqlTable:
    """cql_table validates and quotes a keyspace and table name."""

    def test_quotes_keyspace_and_table(self):
        """Verify both parts are quoted and joined with a dot."""
        assert cql_table("Hivelab", "Pilot2_ARSO_v9") == '"Hivelab"."Pilot2_ARSO_v9"'

    def test_rejects_invalid_keyspace(self):
        """Verify an invalid keyspace name raises a ValidationError."""
        with pytest.raises(ValidationError):
            cql_table('bad"keyspace', "table")

    def test_rejects_invalid_table(self):
        """Verify an invalid table name raises a ValidationError."""
        with pytest.raises(ValidationError):
            cql_table("keyspace", "bad;table")

    def test_rejects_empty_keyspace(self):
        """Verify an empty keyspace name raises a ValidationError."""
        with pytest.raises(ValidationError):
            cql_table("", "table")

    def test_rejects_empty_table(self):
        """Verify an empty table name raises a ValidationError."""
        with pytest.raises(ValidationError):
            cql_table("keyspace", "")
