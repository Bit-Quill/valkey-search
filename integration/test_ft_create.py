from valkey_search_test_case import (
    ValkeySearchClusterTestCase,
    ValkeySearchTestCaseBase,
)
import valkey
import pytest
from valkeytestframework.conftest import resource_port_tracker
from valkeytestframework.util import waiters
import os

INDEX_NAME = "test_replica_index"
CREATE_INDEX_SCHEMA = [
    "FT.CREATE",
    INDEX_NAME,
    "ON",
    "HASH",
    "SCHEMA",
    "embedding",
    "VECTOR",
    "HNSW",
    "12",
    "m",
    "10",
    "TYPE",
    "FLOAT32",
    "DIM",
    "100",
    "DISTANCE_METRIC",
    "COSINE",
    "EF_CONSTRUCTION",
    "5",
    "EF_RUNTIME",
    "10",
]


def ft_create_fails_on_replica(primary_client, replica_client):
    # Test that FT.CREATE fails on replica
    with pytest.raises(valkey.exceptions.ResponseError) as e:
        replica_client.execute_command(*CREATE_INDEX_SCHEMA)
    assert "You can't write against a read only replica" in str(e.value)

    # Verify that FT.CREATE works on master
    result = primary_client.execute_command(*CREATE_INDEX_SCHEMA)
    assert result == b"OK"
    assert primary_client.execute_command("FT._LIST") == [
        INDEX_NAME.encode("utf-8")
    ]

    # Test again that FT.CREATE fails on replica
    with pytest.raises(valkey.exceptions.ResponseError) as e:
        replica_client.execute_command(*CREATE_INDEX_SCHEMA)
    assert "You can't write against a read only replica" in str(e.value)


def set_name_limit(client, limit):
    client.execute_command(
        "CONFIG", "SET", "search.max-index-name-length", str(limit)
    )


def create_tag_index(client, name):
    assert client.execute_command(
        "FT.CREATE", name, "ON", "HASH", "PREFIX", "1", "d:",
        "SCHEMA", "t", "TAG"
    ) == b"OK"


class TestSearchFTCreateCME(ValkeySearchClusterTestCase):
    """
    Test suite for FT.CREATE search command. We expect that
    clients will not be able to create index on the replica.
    """

    @pytest.mark.parametrize(
        "setup_test", [{"replica_count": 1}], indirect=True
    )
    def test_ft_create_fails_on_replica_cme(self):
        """Test that FT.CREATE fails when executed on a replica."""
        rg = self.get_replication_group(0)
        ft_create_fails_on_replica(
            rg.get_primary_connection(), rg.get_replica_connection(0)
        )


class TestSearchFTCreateCMD(ValkeySearchTestCaseBase):
    """
    Test suite for FT.CREATE search command. We expect that
    clients will not be able to create index on the replica.
    """

    @pytest.mark.parametrize(
        "setup_test", [{"replica_count": 1}], indirect=True
    )
    def test_ft_create_fails_on_replica_cmd(self):
        """Test that FT.CREATE fails when executed on a replica."""
        ft_create_fails_on_replica(
            self.get_primary_connection(),
            self.get_replica_connection(0),
        )

    def test_index_name_length_limit(self):
        """The limit counts bytes, so 4 two-byte characters fit in 8."""
        client = self.server.get_new_client()
        set_name_limit(client, 8)
        assert client.execute_command(
            "FT.CREATE", "éééé", "SCHEMA", "t", "TAG"
        ) == b"OK"
        with pytest.raises(valkey.exceptions.ResponseError) as e:
            client.execute_command("FT.CREATE", "ééééa", "SCHEMA", "t", "TAG")
        assert "An index name can have a maximum length of 8." in str(e.value)
        # MULTI runs the command as the client, so the limit applies.
        pipe = client.pipeline(transaction=True)
        pipe.execute_command("FT.CREATE", "ééééa", "SCHEMA", "t", "TAG")
        result = pipe.execute(raise_on_error=False)
        assert "An index name can have a maximum length of 8." in str(result[0])

    def test_index_name_length_limit_keeps_existing_index_on_restart(self):
        """Lowering the limit keeps an existing long index across a restart."""
        client = self.server.get_new_client()
        create_tag_index(client, "longname")
        client.execute_command("HSET", "d:1", "t", "x")
        set_name_limit(client, 4)
        client.execute_command("CONFIG", "REWRITE")
        client.execute_command("SAVE")
        self.server.restart(remove_rdb=False)
        client = self.server.get_new_client()
        assert client.execute_command("FT._LIST") == [b"longname"]
        waiters.wait_for_true(
            lambda: client.execute_command("FT.SEARCH", "longname", "@t:{x}")[0]
            == 1
        )

    @pytest.mark.parametrize(
        "setup_test", [{"replica_count": 1}], indirect=True
    )
    def test_index_name_length_limit_replicates_existing_index(self):
        """A replica with a lower limit still receives an existing long index."""
        primary = self.get_primary_connection()
        replica = self.get_replica_connection(0)
        set_name_limit(replica, 4)
        create_tag_index(primary, "longname")
        primary.execute_command("WAIT", "1", "0")
        assert replica.execute_command("FT._LIST") == [b"longname"]

    def test_same_field_as_text_and_tag(self):
        """Regression test for issue #1195.

        The same source field may be indexed multiple times under distinct
        aliases (e.g. once as TEXT and once as TAG). This used to be rejected
        with "Duplicate field in schema". Validate that the index is created
        and that both aliases are independently queryable.
        """
        client = self.server.get_new_client()

        # The exact command from the issue report.
        assert client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "blog:post:",
            "SCHEMA",
            "sku", "AS", "sku_text", "TEXT",
            "sku", "AS", "sku_tag", "TAG", "SORTABLE",
        ) == b"OK"

        assert client.execute_command(
            "HSET", "blog:post:1", "sku", "widget"
        ) == 1

        # The TAG alias matches the whole value.
        result = client.execute_command(
            "FT.SEARCH", "idx", "@sku_tag:{widget}", "NOCONTENT"
        )
        assert result[0] == 1
        assert result[1] == b"blog:post:1"

        # The TEXT alias matches the tokenized value.
        result = client.execute_command(
            "FT.SEARCH", "idx", "@sku_text:widget", "NOCONTENT"
        )
        assert result[0] == 1
        assert result[1] == b"blog:post:1"

    def test_duplicate_alias_still_rejected(self):
        """Two attributes sharing the same alias must still be rejected."""
        client = self.server.get_new_client()
        with pytest.raises(valkey.exceptions.ResponseError) as e:
            client.execute_command(
                "FT.CREATE", "iddup", "ON", "HASH",
                "SCHEMA",
                "sku", "AS", "dup", "TEXT",
                "price", "AS", "dup", "TAG",
            )
        assert "Duplicate field in schema - dup" in str(e.value)

    def test_nohl_and_sortable_unf_accepted(self):
        """Regression test for issues #1370 and #1371.

        NOHL and SORTABLE UNF are RediSearch compatibility no-ops: highlighting
        is not implemented, and SORTBY already compares the raw field value.
        """
        client = self.server.get_new_client()

        assert client.execute_command(
            "FT.CREATE", "idxcompat", "ON", "HASH", "PREFIX", "1", "p:",
            "NOHL",
            "SCHEMA",
            "sku", "TAG", "SORTABLE", "UNF",
            "price", "NUMERIC", "SORTABLE", "UNF",
        ) == b"OK"

        assert client.execute_command("HSET", "p:1", "sku", "a", "price", "2") == 2
        assert client.execute_command("HSET", "p:2", "sku", "B", "price", "1") == 2

        result = client.execute_command(
            "FT.SEARCH", "idxcompat", "@sku:{B}", "NOCONTENT"
        )
        assert result[0] == 1
        assert result[1] == b"p:2"

        # UNF ordering is raw bytes, so uppercase 'B' precedes lowercase 'a'.
        result = client.execute_command(
            "FT.SEARCH", "idxcompat", "@price:[0 10]",
            "SORTBY", "sku", "ASC", "NOCONTENT",
        )
        assert result[0] == 2
        assert result[1] == b"p:2"
        assert result[2] == b"p:1"

    def test_unf_without_sortable_rejected(self):
        """A bare UNF is not valid RediSearch syntax and must still fail."""
        client = self.server.get_new_client()
        with pytest.raises(valkey.exceptions.ResponseError) as e:
            client.execute_command(
                "FT.CREATE", "idxunf", "ON", "HASH",
                "SCHEMA",
                "sku", "TAG", "UNF",
            )
        assert "UNF" in str(e.value)
