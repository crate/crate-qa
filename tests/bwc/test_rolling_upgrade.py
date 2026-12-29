import threading
import unittest
from crate.client import connect
from crate.client.cursor import Cursor
from crate.client.connection import Connection
from crate.client.exceptions import ProgrammingError
from cr8.run_crate import CrateNode, wait_until
from crate.qa.minio_svr import MinioServer, _is_up

from crate.qa.tests import NodeProvider, insert_data, wait_for_active_shards, UpgradePath, assert_busy, FIXED_PORT_RANGE

# The logical replication flow for partitioned tables requires https://github.com/crate/crate/pull/20292
# available on or after 6.4.6.
PARTITION_REPLICATION_MIN_VERSION = (6, 4, 6)

# Subscribers skip new tables/partitions created on a publisher with a higher major/minor version and
# mark the relation as failed, instead of failing the whole subscription.
LR_SKIP_INCOMPATIBLE_PARTITIONS_MIN_VERSION = (6, 5, 4)

ROLLING_UPGRADES_V5 = (
    UpgradePath('5.9.x', '5.10.x'),
)

ROLLING_UPGRADES_V6 = (
    UpgradePath('5.2.x', '5.3.x'),
    UpgradePath('5.3.x', '5.4.x'),
    UpgradePath('5.4.x', '5.5.x'),
    UpgradePath('5.5.x', '5.6.x'),
    UpgradePath('5.6.x', '5.7.x'),
    UpgradePath('5.7.x', '5.8.x'),
    UpgradePath('5.8.x', '5.9.x'),
    UpgradePath('5.9.x', '5.10.x'),
    UpgradePath('5.10.x', '6.0.x'),
    UpgradePath('6.0.x', '6.1.x'),
    UpgradePath('6.1.x', '6.2.x'),
    UpgradePath('6.2.x', '6.3.x'),
    UpgradePath('6.3.x', '6.4.x'),
    UpgradePath('6.4.x', '6.4'),
    UpgradePath('6.4', '6.5.x'),
    UpgradePath('6.5.x', '6.5'),
    UpgradePath('6.5', 'latest-nightly'),
)


class RollingUpgradeTest(NodeProvider, unittest.TestCase):

    def test_rolling_upgrade_5_to_5(self):
        print("")  # force newline for first print
        for path in ROLLING_UPGRADES_V5:
            print(f"From {path.from_version}")
            with self.subTest(repr(path)):
                try:
                    self.setUp()
                    self._test_rolling_upgrade(path, nodes=3)
                finally:
                    self.tearDown()

    def test_rolling_upgrade_5_to_6(self):
        print("")  # force newline for first print
        for path in ROLLING_UPGRADES_V6:
            print(f"From {path.from_version}")
            with self.subTest(repr(path)):
                try:
                    self.setUp()
                    self._test_rolling_upgrade(path, nodes=3)
                finally:
                    self.tearDown()

    def test_oid_behavior_during_rolling_upgrade_6_2_to_6_3(self):
        print("test_oid_behavior_during_rolling_upgrade_6_2_to_6_3")
        path = UpgradePath('6.2', '6.3')
        self.setUp()
        try:
            self._test_rolling_upgrade_with_oid_checks(path, nodes=3)
        finally:
            self.tearDown()

    def _test_rolling_upgrade(self, path: UpgradePath, nodes: int):
        """
        Test a rolling upgrade across given versions.
        An initial test cluster is started and then subsequently each node in
        the cluster is upgraded to the new version.
        After each upgraded node a SQL statement is executed that involves all
        nodes in the cluster, in order to check if communication between nodes
        is possible.
        """

        shards = nodes
        replicas = 1
        expected_active_shards = 0

        settings = {
            "transport.netty.worker_count": 16,
            'lang.js.enabled': 'true'
        }
        cluster = self._new_cluster(path.from_version, nodes, settings=settings)
        cluster.start()
        node = cluster.node()
        remote_node = None
        with connect(node.http_url, error_trace=True) as conn:
            new_shards = init_data(conn, node.version, shards, replicas)
            expected_active_shards += new_shards
            if node.version >= (5, 7, 0):
                remote_cluster = self._new_cluster(path.from_version, 1, settings=settings, explicit_discovery=False)
                remote_cluster.start()
                remote_node = remote_cluster.node()
                with connect(remote_node.http_url, error_trace=True) as remote_conn:
                    new_shards = init_foreign_data_wrapper_data(conn, remote_conn, node.addresses.psql.port, remote_node.addresses.psql.port)
                    expected_active_shards += new_shards
                    if node.version >= (5, 10, 0):
                        local_active_shards = expected_active_shards
                        remote_active_shards = new_shards
                        new_shards = init_logical_replication_data(self, conn, remote_conn, node.addresses.transport.port, remote_node.addresses.transport.port, local_active_shards, remote_active_shards, node.version)
                        expected_active_shards += new_shards

        for idx, node in enumerate(cluster):
            # Enforce an old version node be a handler to make sure that an upgraded node can serve 'select *' from an old version node.
            # Otherwise upgraded node simply requests N-1 columns from old version with N columns and it always works.
            # Was a regression for 5.7 <-> 5.8
            with connect(node.http_url, error_trace=True) as old_node_conn:
                c = old_node_conn.cursor()
                c.execute("SELECT * from sys.nodes")
                res = c.fetchall()
                self.assertEqual(len(res), 3)

            print(f"    upgrade node {idx} to {path.to_version}")
            new_node = self.upgrade_node(node, path.to_version)
            cluster[idx] = new_node

            # Connect with crate user first and wait for shards to ensure recovery is finished
            with connect(cluster.node().http_url, error_trace=True) as conn:
                c = conn.cursor()
                wait_for_active_shards(c)

            # Run a query as a user created on an older version (ensure user is read correctly from cluster state, auth works, etc)
            with connect(cluster.node().http_url, username='arthur', password='secret', error_trace=True) as custom_user_conn:
                c = custom_user_conn.cursor()
                wait_for_active_shards(c)
                c.execute("SELECT 1")
                # has no privilege
                with self.assertRaises(ProgrammingError):
                    c.execute("EXPLAIN SELECT * FROM doc.t1")
                # has privilege
                c.execute("EXPLAIN SELECT * FROM doc.v1")

            with connect(new_node.http_url, error_trace=True) as conn:
                c = conn.cursor()
                new_shards = self._test_queries_on_new_node(idx, c, node, new_node, nodes, shards, expected_active_shards)
                expected_active_shards += new_shards
                if node.version >= (5, 7, 0):
                    assert remote_node is not None
                    with connect(remote_node.http_url, error_trace=True) as remote_conn:
                        test_foreign_data_wrapper(self, conn, remote_conn)
                        if node.version >= (5, 10, 0):
                            # A shard hosted on an upgraded node is written with the newer Lucene format, even if
                            # its table/partition was created with the old version. As soon as a local node runs a
                            # newer major/minor version, the remote subscriber, which is still on the old version,
                            # might not be able to restore new partitions.
                            local_has_newer_nodes = remote_node.version[:2] < new_node.version[:2]
                            remote_can_restore_new_partitions = not local_has_newer_nodes
                            # New tables/partitions are created with the version of the cluster's oldest node.
                            # Only once all local nodes are upgraded, new partitions have the newer version which
                            # the subscriber detects to skip them.
                            all_nodes_upgraded = idx == nodes - 1
                            remote_skips_new_partitions = (
                                local_has_newer_nodes and all_nodes_upgraded and (remote_node.version >= LR_SKIP_INCOMPATIBLE_PARTITIONS_MIN_VERSION)
                            )
                            expected_active_shards += test_logical_replication_queries(
                                self,
                                conn,
                                remote_conn,
                                idx + 1,
                                node.version,
                                remote_can_restore_new_partitions,
                                remote_skips_new_partitions
                            )

        # On the final upgrade step, upgrade the remote cluster as well and ensure replication of
        # new partitions in both directions works again
        if path == ROLLING_UPGRADES_V6[-1]:
            assert remote_node is not None
            print(f"    upgrade remote node to {path.to_version}")
            # Keep the transport port, the local subscription connects to it
            remote_node._settings["transport.tcp.port"] = remote_node.addresses.transport.port
            remote_node = self.upgrade_node(remote_node, path.to_version)
            with connect(cluster.node().http_url, error_trace=True) as conn, \
                    connect(remote_node.http_url, error_trace=True) as remote_conn:
                expected_active_shards += test_logical_replication_after_remote_upgrade(
                    self, conn, remote_conn, partition=nodes + 1)

        # Finally validate that all shards (primaries and replicas) of all partitions are started
        # and writes into the partitioned table while upgrading were successful
        with connect(cluster.node().http_url, error_trace=True) as conn:
            c = conn.cursor()
            c.execute("REFRESH TABLE doc.parted")
            wait_for_active_shards(c, expected_active_shards)
            c.execute('''
                SELECT count(*)
                FROM doc.parted
            ''')
            res = c.fetchone()
            self.assertEqual(res[0], nodes + 1)

            # Ensure Arthur can be dropped and re-added
            c.execute("drop user arthur")
            c.execute("select * from sys.privileges")
            self.assertEqual(c.fetchall(), [])

            # Ensure view 'v' can be dropped and re-added
            c.execute("DROP VIEW doc.v1")
            c.execute("CREATE VIEW doc.v1 AS SELECT 11")
            c.execute("SELECT * FROM doc.v1")
            self.assertEqual(c.fetchall(), [[11]])

    def _test_queries_on_new_node(self,
                                  idx: int,
                                  c: Cursor,
                                  old_node: CrateNode,
                                  new_node: CrateNode,
                                  num_nodes: int,
                                  shards_per_partition: int,
                                  current_shards: int) -> int:
        wait_for_active_shards(c, current_shards)
        new_shards = 0

        # Ensure table swaps work - the 4 swaps are equivalent to no swaps at all
        if old_node.version >= (5, 6, 0):
            c.execute("""
                SELECT table_name, column_name, data_type
                FROM information_schema.columns
                WHERE table_schema = 'doc' AND table_name IN ('parted', 't1', 't3')
                ORDER BY 1, 2
            """)
            columns = c.fetchall()
            c.execute("""
                SELECT table_name, number_of_shards, number_of_replicas
                FROM information_schema.tables
                WHERE table_schema = 'doc' AND table_name IN ('parted', 't1', 't3')
                ORDER BY 1
            """)
            tables = c.fetchall()

            c.execute("alter cluster swap table doc.parted to doc.t1")
            c.execute("alter cluster swap table doc.t1 to doc.t3")
            c.execute("alter cluster swap table doc.t3 to doc.parted")
            c.execute("alter cluster swap table doc.t3 to doc.t1")

            c.execute("""
                SELECT table_name, column_name, data_type
                FROM information_schema.columns
                WHERE table_schema = 'doc' AND table_name IN ('parted', 't1', 't3')
                ORDER BY 1, 2
            """)
            self.assertEqual(c.fetchall(), columns)
            c.execute("""
                SELECT table_name, number_of_shards, number_of_replicas
                FROM information_schema.tables
                WHERE table_schema = 'doc' AND table_name IN ('parted', 't1', 't3')
                ORDER BY 1
            """)
            self.assertEqual(c.fetchall(), tables)

        c.execute("select name from sys.users order by 1")
        self.assertEqual(c.fetchall(), [["arthur"], ["crate"]])

        c.execute("select * from sys.privileges order by ident")
        self.assertEqual(
            c.fetchall(),
            [['TABLE', 'arthur', 'crate', 'doc.t1', 'DENY', 'DQL'],
                ['CLUSTER', 'arthur', 'crate', None, 'GRANT', 'DQL']])

        c.execute("REFRESH TABLE doc.t1")
        c.execute('''
            SELECT type, AVG(value)
            FROM doc.t1
            GROUP BY type
        ''')
        c.fetchall()
        # Ensure aggregation with different intermediate input works, this was an regression for 4.1 <-> 4.2
        c.execute('''
            SELECT type, count(distinct value)
            FROM doc.t1
            GROUP BY type
        ''')
        c.fetchall()

        # Ensure scalar symbols are working across versions
        c.execute('''
            SELECT type, value + 1
            FROM doc.t1
            WHERE value > 1
            LIMIT 1
        ''')
        c.fetchone()
        c.execute('SELECT type, value + 1 FROM doc.v1 WHERE value > 1 LIMIT 1')
        c.fetchone()

        # Ensure match queries work. Table level dedicated index column mapping has been changed in 5.4.
        c.execute('''
            SELECT value, title, author
            FROM doc.t1
            WHERE MATCH(composite_nested_ft, 'matchMe')
            ORDER BY value
        ''')
        res = c.fetchall()
        self.assertEqual(res, [
            [1.0, "matchMe title", {"name": "no match name"}],
            [2.0, "no match title", {"name": "matchMe name"}],
        ])

        # Dynamically added empty arrays and ignored object sub-columns are indexed with special prefix starting from 5.5
        # Ensure that reading such columns work across all versions.
        # Related to https://github.com/crate/crate/commit/278d45f176e7d1d3215118255cd69afd2d3786ee
        c.execute('''
            SELECT author, o['dyn_ignored_subcol']
            FROM doc.t1
            WHERE title = 'prefix_check'
        ''')
        res = c.fetchall()
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0][0], {'dyn_empty_array': []})
        self.assertEqual(res[0][1], 'hello')

        c.execute("select routine_name from information_schema.routines where routine_type = 'FUNCTION'")
        self.assertEqual(c.fetchall(), [
            ["foo"],
        ])

        # Ensure that inserts are working while upgrading
        c.execute(
            "INSERT INTO doc.t1 (type, value, title, author) VALUES (3, 3, 'some title', {name='nothing to see, move on'})")

        # Ensure that inserts, which will create a new partition, are working while upgrading
        c.execute("INSERT INTO doc.parted (id, value) VALUES (?, ?)", [idx + 10, idx + 10])
        new_shards += shards_per_partition

        # Ensure table/partition versions created are correct
        if old_node.version >= (5, 0, 0):
            c.execute("insert into doc.t2 (a, b) values (?, ?)", [idx, idx])
            c.execute("refresh table t2")
            c.execute("select a, b, c>=1 and c<=2, d>a+b from doc.t2 where a = ?", [idx])
            self.assertEqual(c.fetchall(), [[idx, idx, True, True]])
            old_version = '.'.join(map(str, old_node.version))
            c.execute("select distinct(version['created']) from information_schema.tables where table_name = 't2'")
            self.assertEqual(c.fetchall(), [[old_version]])
            # There was a behavior change in 5.9. After fully upgrading all nodes in the cluster, newly added
            # partitions' version created will follow the upgraded version.
            # E.g., when 5.9 -> 5.10 is completed, the version created for new partitions will be 5.10
            if old_node.version >= (5, 9, 0):
                c.execute("insert into doc.t3 (a, b) values (?, ?)", [idx, idx])
                new_shards += 1
                c.execute("refresh table t3")
                c.execute("select a, b, c>=1 and c<=2, d>a+b from doc.t3 where a = ?", [idx])
                self.assertEqual(c.fetchall(), [[idx, idx, True, True]])
                c.execute("select distinct(version['created']) from information_schema.tables where table_name = 't3'")
                self.assertEqual(c.fetchall(), [[old_version]])
                partition_version = old_version
                if idx == num_nodes - 1:
                    # the partition added after all nodes are upgraded should follow the upgraded(latest) version
                    partition_version = '.'.join(map(str, new_node.version))
                c.execute("select version['created'] from information_schema.table_partitions where table_name = 't3' and values['a'] = ?", [idx])
                self.assertEqual(c.fetchall(), [[partition_version]])
        return new_shards


def get_table_oids(conn) -> dict[str, int]:
    c = conn.cursor()
    c.execute("""
        SELECT relname, oid
        FROM pg_catalog.pg_class
        WHERE relname IN (
              't1',
              't2',
              't3',
              'parted',
              'y',
              'remote_y',
              'x',
              'rx'
          )
    """)
    pg_class_oids = dict(c.fetchall())

    c.execute("""
        SELECT *
        FROM (
            VALUES
                ('t1', 'doc.t1'::regclass),
                ('t2', 'doc.t2'::regclass),
                ('t3', 'doc.t3'::regclass),
                ('parted', 'doc.parted'::regclass),
                ('y', 'doc.y'::regclass),
                ('remote_y', 'doc.remote_y'::regclass),
                ('x', 'doc.x'::regclass),
                ('rx', 'doc.rx'::regclass)
        ) AS oids(relname, oid)
    """)
    regclass_oids = dict(c.fetchall())

    assert pg_class_oids == regclass_oids, (
        f"pg_class OIDs differ from regclass OIDs: "
        f"pg_class={pg_class_oids}, regclass={regclass_oids}"
    )
    return pg_class_oids


def init_data(conn: Connection, version: tuple[int, int, int], shards: int, replicas: int) -> int:
    new_shards = 0
    c = conn.cursor()
    c.execute("create user arthur with (password = 'secret')")
    c.execute("grant dql to arthur")
    c.execute(f'''
        CREATE TABLE doc.t1 (
            type BYTE,
            value FLOAT,
            title string,
            author object as (
                name string
            ),
            o object(ignored) as (a int),
            index composite_nested_ft using fulltext(title, author['name']) with(analyzer = 'stop')
        ) CLUSTERED INTO {shards} SHARDS
        WITH (number_of_replicas={replicas})
    ''')
    new_shards = shards + (shards * replicas)
    c.execute("deny dql on table doc.t1 to arthur")
    c.execute("CREATE VIEW doc.v1 AS SELECT type, title, value FROM doc.t1")
    insert_data(conn, 'doc', 't1', 1000)
    c.execute("INSERT INTO doc.t1 (type, value, title, author) VALUES (1, 1, 'matchMe title', {name='no match name'})")
    c.execute("INSERT INTO doc.t1 (type, value, title, author) VALUES (2, 2, 'no match title', {name='matchMe name'})")
    c.execute("INSERT INTO doc.t1 (title, author, o) VALUES ('prefix_check', {\"dyn_empty_array\" = []}, {\"dyn_ignored_subcol\" = 'hello'})")

    if version >= (5, 0, 0):
        c.execute('''
            create table doc.t2 (
                a int primary key,
                b int not null,
                c int default (random() + 1),
                d generated always as (a + b + c),
                constraint d CHECK (d > a + b)
            ) clustered into 1 shards with (number_of_replicas = 0)
        ''')
        new_shards += 1
        c.execute('''
            create table doc.t3 (
                a int primary key,
                b int not null,
                c int default (random() + 1),
                d generated always as (a + b + c),
                constraint d CHECK (d > a + b)
            ) partitioned by (a) clustered into 1 shards with (number_of_replicas = 0)
        ''')

    c.execute('''
        CREATE FUNCTION foo(INT)
        RETURNS INT
        LANGUAGE JAVASCRIPT
        AS 'function foo(a) { return a + 1 }';
    ''')
    c.execute(f'''
        CREATE TABLE doc.parted (
            id INT,
            value INT,
            f_value GENERATED ALWAYS AS foo(value)
        ) CLUSTERED INTO {shards} SHARDS
        PARTITIONED BY (id)
        WITH (number_of_replicas=0, "write.wait_for_active_shards"=1)
    ''')
    c.execute("INSERT INTO doc.parted (id, value) VALUES (1, 1)")
    new_shards += shards
    return new_shards


def init_foreign_data_wrapper_data(local_conn: Connection, remote_conn: Connection, local_psql_port: int, remote_psql_port: int) -> int:
    assert 5430 <= local_psql_port <= 5440 and 5430 <= remote_psql_port <= 5440

    c = local_conn.cursor()
    rc = remote_conn.cursor()

    c.execute("create table doc.y (a int) clustered into 1 shards with (number_of_replicas=0)")
    rc.execute("create table doc.y (a int) clustered into 1 shards with (number_of_replicas=0)")
    new_shards = 1

    rc.execute(f"CREATE SERVER source FOREIGN DATA WRAPPER jdbc OPTIONS (url 'jdbc:postgresql://localhost:{local_psql_port}/')")
    c.execute(f"CREATE SERVER remote FOREIGN DATA WRAPPER jdbc OPTIONS (url 'jdbc:postgresql://localhost:{remote_psql_port}/')")

    rc.execute("CREATE FOREIGN TABLE doc.remote_y (a int) SERVER source OPTIONS (schema_name 'doc', table_name 'y')")
    c.execute("CREATE FOREIGN TABLE doc.remote_y (a int) SERVER remote OPTIONS (schema_name 'doc', table_name 'y')")

    wait_for_active_shards(c)
    wait_for_active_shards(rc)

    # The same number of shards is added to local and remote clusters
    return new_shards


def test_foreign_data_wrapper(self, local_conn: Connection, remote_conn: Connection):
    c = local_conn.cursor()
    rc = remote_conn.cursor()

    rc.execute("select count(a) from doc.remote_y")
    count = rc.fetchall()[0][0]
    c.execute("insert into doc.y values (1)")
    c.execute("refresh table doc.y")
    rc.execute("select count(a) from doc.remote_y")
    self.assertEqual(rc.fetchall()[0][0], count + 1)

    c.execute("select count(a) from doc.remote_y")
    count = c.fetchall()[0][0]
    rc.execute("insert into doc.y values (1)")
    rc.execute("refresh table doc.y")
    c.execute("select count(a) from doc.remote_y")
    self.assertEqual(c.fetchall()[0][0], count + 1)


def init_logical_replication_data(self, local_conn: Connection, remote_conn: Connection, local_transport_port: int, remote_transport_port: int, local_active_shards: int, remote_active_shards: int, version: tuple[int, int, int]) -> int:
    assert local_transport_port in FIXED_PORT_RANGE and 4300 <= remote_transport_port <= 4310

    c = local_conn.cursor()
    rc = remote_conn.cursor()

    c.execute("create table doc.x (a int) clustered into 1 shards with (number_of_replicas=0)")
    rc.execute("create table doc.rx (a int) clustered into 1 shards with (number_of_replicas=0)")

    c.execute("create publication p for table doc.x")
    rc.execute("create publication rp for table doc.rx")

    rc.execute(f"create subscription rs connection 'crate://localhost:{local_transport_port}?user=crate&sslmode=sniff' publication p")
    c.execute(f"create subscription s connection 'crate://localhost:{remote_transport_port}?user=crate&sslmode=sniff' publication rp")

    new_shards = 2  # 1 shard for doc.x and another 1 shard for doc.rx
    wait_for_active_shards(rc, remote_active_shards + new_shards)
    wait_for_active_shards(c, local_active_shards + new_shards)
    assert_busy(lambda: self.assertEqual(num_docs(rc, "doc.x"), 0))
    assert_busy(lambda: self.assertEqual(num_docs(c, "doc.rx"), 0))

    if version >= PARTITION_REPLICATION_MIN_VERSION:
        c.execute("create table doc.x_partitioned (a int, p int) partitioned by (p) clustered into 1 shards with (number_of_replicas=0)")
        c.execute("insert into doc.x_partitioned values (1, 0)")
        c.execute("refresh table doc.x_partitioned")

        rc.execute("create table doc.rx_partitioned (a int, p int) partitioned by (p) clustered into 1 shards with (number_of_replicas=0)")
        rc.execute("insert into doc.rx_partitioned values (1, 0)")
        rc.execute("refresh table doc.rx_partitioned")

        c.execute("create publication p_partitioned for table doc.x_partitioned")
        rc.execute("create publication rp_partitioned for table doc.rx_partitioned")

        rc.execute(f"create subscription rs_partitioned connection 'crate://localhost:{local_transport_port}?user=crate&sslmode=sniff' publication p_partitioned")
        c.execute(f"create subscription s_partitioned connection 'crate://localhost:{remote_transport_port}?user=crate&sslmode=sniff' publication rp_partitioned")

        new_shards += 2  # Two initial partitions
        wait_for_active_shards(rc, remote_active_shards + new_shards)
        wait_for_active_shards(c, local_active_shards + new_shards)
        assert_busy(lambda: self.assertEqual(num_docs(rc, "doc.x_partitioned"), 1))
        assert_busy(lambda: self.assertEqual(num_docs(c, "doc.rx_partitioned"), 1))

    # The same number of shards is added to local and remote clusters
    return new_shards


def test_logical_replication_queries(self,
                                     local_conn: Connection,
                                     remote_conn: Connection,
                                     partition: int,
                                     version: tuple[int, int, int],
                                     remote_can_restore_new_partitions: bool,
                                     remote_skips_new_partitions: bool) -> int:
    new_shards = 0
    c = local_conn.cursor()
    rc = remote_conn.cursor()

    # Cannot drop replicated tables
    with self.assertRaises(ProgrammingError):
        rc.execute("drop table doc.x")
        c.execute("drop table doc.rx")

    num_docs_doc_x = num_docs(rc, "doc.x")
    num_docs_doc_rx = num_docs(c, "doc.rx")

    c.execute("insert into doc.x values (1)")
    c.execute("refresh table doc.x")
    rc.execute("insert into doc.rx values (1)")
    rc.execute("refresh table doc.rx")

    assert_busy(lambda: self.assertEqual(num_docs(rc, "doc.x"), num_docs_doc_x + 1))
    assert_busy(lambda: self.assertEqual(num_docs(c, "doc.rx"), num_docs_doc_rx + 1))

    if version >= PARTITION_REPLICATION_MIN_VERSION:

        # Current counts, the replicated tables can differ if new partitions were skipped in previous iterations
        expected_num_docs_x = num_docs(rc, "doc.x_partitioned")
        expected_num_docs_rx = num_docs(c, "doc.rx_partitioned")

        # Write to an existing partition 0
        c.execute("insert into doc.x_partitioned values (1, 0)")
        c.execute("refresh table doc.x_partitioned")
        rc.execute("insert into doc.rx_partitioned values (1, 0)")
        rc.execute("refresh table doc.rx_partitioned")
        expected_num_docs_x += 1
        expected_num_docs_rx += 1

        assert_busy(lambda: self.assertEqual(num_docs(rc, "doc.x_partitioned"), expected_num_docs_x))
        assert_busy(lambda: self.assertEqual(num_docs(c, "doc.rx_partitioned"), expected_num_docs_rx))

        # Create a new partition, then verify replication after its initial restore.
        # Replicating a partition created on a higher major/minor version to a subscriber with a lower
        # version is not supported (e.g. the Lucene index format can be too new for the subscriber).
        # If the remote subscriber cannot restore the new local partition, it is only created if the subscriber
        # is able to skip it, otherwise only the old -> new direction is tested.
        create_local_partition = remote_can_restore_new_partitions or remote_skips_new_partitions
        for val in (1, 2, 3):
            if create_local_partition:
                c.execute("insert into doc.x_partitioned values (?, ?)", (val, partition))
                c.execute("refresh table doc.x_partitioned")
            rc.execute("insert into doc.rx_partitioned values (?, ?)", (val, partition))
            rc.execute("refresh table doc.rx_partitioned")
            expected_num_docs_rx += 1
            if remote_can_restore_new_partitions:
                expected_num_docs_x += 1

            assert_busy(lambda: self.assertEqual(num_docs(rc, "doc.x_partitioned"), expected_num_docs_x))
            assert_busy(lambda: self.assertEqual(num_docs(c, "doc.rx_partitioned"), expected_num_docs_rx))

        if remote_skips_new_partitions:
            # The new partition is skipped and the relation is marked as failed on the subscriber
            def assert_x_partitioned_failed():
                rc.execute("""
                    SELECT srsubstate, srsubstate_reason
                    FROM pg_subscription_rel
                    WHERE srrelid = 'doc.x_partitioned'::regclass
                """)
                state, reason = rc.fetchone()
                self.assertEqual(state, "e")
                self.assertIn("has version higher than subscriber's minimal node version", reason)
            assert_busy(assert_x_partitioned_failed)

            # Replication of the existing partition continues
            c.execute("insert into doc.x_partitioned values (1, 0)")
            c.execute("refresh table doc.x_partitioned")
            expected_num_docs_x += 1
            assert_busy(lambda: self.assertEqual(num_docs(rc, "doc.x_partitioned"), expected_num_docs_x))

        if create_local_partition:
            new_shards += 2  # One new shard each for x_partitioned and rx_partitioned
        else:
            new_shards += 1  # Only the new shard of the replicated rx_partitioned

    # Number of shards added to the local cluster
    return new_shards


def test_logical_replication_after_remote_upgrade(self, local_conn: Connection, remote_conn: Connection, partition: int) -> int:
    """
    After the remote subscriber is upgraded to the same version as the local publisher, partitions which
    were skipped before must be restored, and replication of new partitions must work in both directions.
    """
    c = local_conn.cursor()
    rc = remote_conn.cursor()
    wait_for_active_shards(rc)

    # Partitions skipped while the remote was on an older version are restored now
    num_docs_x = num_docs(c, "doc.x_partitioned")
    assert_busy(lambda: self.assertEqual(num_docs(rc, "doc.x_partitioned"), num_docs_x))

    def assert_x_partitioned_monitoring():
        rc.execute("""
            SELECT srsubstate, srsubstate_reason
            FROM pg_subscription_rel
            WHERE srrelid = 'doc.x_partitioned'::regclass
        """)
        self.assertEqual(rc.fetchone(), ["r", None])
    assert_busy(assert_x_partitioned_monitoring)

    # New partitions are replicated in both directions
    expected_num_docs_x = num_docs_x
    expected_num_docs_rx = num_docs(c, "doc.rx_partitioned")
    for val in (1, 2, 3):
        c.execute("insert into doc.x_partitioned values (?, ?)", (val, partition))
        c.execute("refresh table doc.x_partitioned")
        rc.execute("insert into doc.rx_partitioned values (?, ?)", (val, partition))
        rc.execute("refresh table doc.rx_partitioned")
        expected_num_docs_x += 1
        expected_num_docs_rx += 1

        assert_busy(lambda: self.assertEqual(num_docs(rc, "doc.x_partitioned"), expected_num_docs_x))
        assert_busy(lambda: self.assertEqual(num_docs(c, "doc.rx_partitioned"), expected_num_docs_rx))

    # One new shard each for x_partitioned and rx_partitioned on the local cluster
    return 2


def num_docs(cursor, table_name):
    try:
        cursor.execute(f"refresh table {table_name}")
        cursor.execute(f"select count(*) from {table_name}")
        return cursor.fetchall()[0][0]
    except ProgrammingError as e:
        if "ShardNotFoundException" not in str(e):
            raise
        # Let assert_busy retry while the subscriber is restoring shards.
        raise AssertionError(str(e)) from e


class RollingUpgradeOidTest(NodeProvider, unittest.TestCase):

    def setUp(self):
        super().setUp()
        self.minio = MinioServer()
        self.addCleanup(self.minio.close)
        self.minio_thread = threading.Thread(target=self.minio.run, daemon=True)
        self.minio_thread.start()
        wait_until(lambda: _is_up('127.0.0.1', 9000))

    def test_oid_behavior_during_rolling_upgrade_6_2_to_6_3(self):
        print("test_oid_behavior_during_rolling_upgrade_6_2_to_6_3")
        path = UpgradePath('6.2', '6.3')
        self._test_rolling_upgrade_with_oid_checks(path, nodes=3)

    def _test_rolling_upgrade_with_oid_checks(self, path, nodes):
        shards = nodes
        replicas = 1
        expected_active_shards = 0
        settings = {
            'lang.js.enabled': 'true'
        }

        cluster = self._new_cluster(path.from_version, nodes, settings=settings)
        cluster.start()
        node = cluster.node()
        with connect(node.http_url, error_trace=True) as conn:
            new_shards = init_data(conn, node.version, shards, replicas)
            expected_active_shards += new_shards
            remote_cluster = self._new_cluster(path.from_version, 1, settings=settings, explicit_discovery=False)
            remote_cluster.start()
            remote_node = remote_cluster.node()
            with connect(remote_node.http_url, error_trace=True) as remote_conn:
                new_shards = init_foreign_data_wrapper_data(conn, remote_conn, node.addresses.psql.port, remote_node.addresses.psql.port)
                expected_active_shards += new_shards

                local_active_shards = expected_active_shards
                remote_active_shards = new_shards
                new_shards = init_logical_replication_data(self, conn, remote_conn, node.addresses.transport.port, remote_node.addresses.transport.port, local_active_shards, remote_active_shards, node.version)
                expected_active_shards += new_shards

        with connect(node.http_url, error_trace=True) as conn:
            c = conn.cursor()
            c.execute('CREATE TABLE s1(a1 INT)')
            c.execute('INSERT INTO s1 VALUES(1)')
            c.execute('''
                CREATE REPOSITORY repo TYPE S3
                WITH (access_key = 'minio', secret_key = 'miniostorage',
                      bucket='backups', endpoint = '127.0.0.1:9000', protocol = 'http')
            ''')
            try:
                c.execute('DROP SNAPSHOT repo.snapshot')
            except ProgrammingError:
                pass
            c.execute('CREATE SNAPSHOT repo.snapshot TABLE doc.s1 WITH (wait_for_completion = true)')
            c.execute('DROP TABLE s1')

        cluster_nodes = list(cluster)
        for idx, node in enumerate(cluster):
            print(f"    upgrade node {idx} to {path.to_version}")
            new_node = self.upgrade_node(node, path.to_version)
            cluster_nodes[idx] = new_node

            with connect(new_node.http_url, error_trace=True) as conn:
                c = conn.cursor()
                wait_for_active_shards(c)

                test_snapshot_oids(self, cluster_nodes)
                test_table_oids(self, cluster_nodes)


def test_snapshot_oids(self, cluster):
    expected_oid = -1439880087
    is_master_on_6_3 = master_on_6_3(cluster)

    for idx, node in enumerate(cluster):
        with connect(node.http_url, error_trace=True) as conn:
            c = conn.cursor()

            restored_table_name = "s1"
            c.execute("RESTORE SNAPSHOT repo.snapshot ALL WITH (wait_for_completion = true)")
            c.execute("SELECT oid FROM pg_catalog.pg_class WHERE relname = ?", [restored_table_name])
            restored_oid = c.fetchone()[0]

            if node.version >= (6, 3, 0) and is_master_on_6_3:
                self.assertTrue(
                    restored_oid != 0 and restored_oid != expected_oid,
                    f"When the master node and the current node is upgraded, restored table '{restored_table_name}' is expected to be assigned and diff from legacy OidHash but got '{restored_oid}'"
                )
            else:
                self.assertEqual(
                    restored_oid, expected_oid,
                    f"When the master node or the current node is not upgraded, restored table '{restored_table_name}' is expected to return '{expected_oid}', but got '{restored_oid}'"
                )

            c.execute(f"DROP TABLE doc.{restored_table_name}")


def test_table_oids(self, cluster):
    # table oids generated by OidHash on 6.2 node
    table_oid_hash = {
        't1': 728874843,
        't2': 1737494392,
        't3': 923817332,
        'parted': 759845467,
        'y': 390511951,
        'remote_y': -1197193175,
        'x': 1317123279,
        'rx': 2085238767,
        'q0': -1068555959,
        'q1': -1410726986,
        'q2': 1473960846,
    }

    is_master_on_6_3 = master_on_6_3(cluster)

    for idx, node in enumerate(cluster):
        with connect(node.http_url, error_trace=True) as conn:
            c = conn.cursor()
            current_oids_dict = get_table_oids(conn)

            # Test tables created before 6.3
            for table_name, actual_oid in current_oids_dict.items():
                expected_oid = table_oid_hash.get(table_name)
                self.assertEqual(
                    actual_oid, expected_oid,
                    f"Table '{table_name}' created before 6.3 expected to return {expected_oid}, got {actual_oid}"
                )
                c.execute("SELECT pg_table_is_visible(?)", [actual_oid])
                self.assertTrue(
                    c.fetchone()[0],
                    f"Table '{table_name}' created before 6.3 expected to be visible with OID {actual_oid}"
                )

            # Test tables created on 6.3
            table_name = f"q{idx}"
            c.execute(f"CREATE TABLE {table_name} (a int)")
            c.execute("SELECT oid FROM pg_catalog.pg_class WHERE relname = ?", [table_name])
            new_oid = c.fetchone()[0]

            expected_oid = table_oid_hash.get(table_name)

            if node.version >= (6, 3, 0) and is_master_on_6_3:
                self.assertTrue(
                    new_oid != 0 and new_oid != expected_oid,
                    f"When the master node and the current node is upgraded, table '{table_name}' created on 6.3 is expected to be assigned and diff from legacy OidHash but got '{new_oid}'"
                )
            else:
                self.assertEqual(
                    new_oid, expected_oid,
                    f"When the master node or the current node is not upgraded, table '{table_name}' created on 6.3 is expected to return '{expected_oid}', but got '{new_oid}'"
                )

            c.execute(f"DROP TABLE {table_name}")


def master_on_6_3(cluster) -> bool:
    with connect(cluster[0].http_url, error_trace=True) as conn:
        c = conn.cursor()
        c.execute("SELECT version['number'] FROM sys.nodes WHERE is_master = TRUE")
        master_version_str = c.fetchone()[0]
        master_version = tuple(map(int, master_version_str.split('.')))
        return (6, 3, 0) <= master_version
