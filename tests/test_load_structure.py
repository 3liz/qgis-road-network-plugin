"""Tests for Processing algorithms."""

import json

import unittest

from pathlib import Path
from typing import Optional

import psycopg
import pytest

from qgis import processing
from qgis.core import (
    Qgis,
    QgsCoordinateReferenceSystem,
    QgsFeature,
    QgsGeometry,
    QgsPointXY,
    QgsProcessingException,
    QgsProviderConnectionException,
    QgsDataSourceUri,
    QgsProject,
    QgsRuleBasedRenderer,
    QgsVectorLayer,
)

from roadnetwork.actions import runner
from roadnetwork.graph_issues import (
    ISSUE_ACTIONS,
    ISSUES_RUN_PROPERTY,
    editing_schema_layers,
    id_list,
    json_dict,
    run_fix,
    setup_issues_layer,
)
from roadnetwork.plugin_tools.feedback import LoggerProcessingFeedBack
from roadnetwork.plugin_tools.resources import (
    available_migrations,
    schema_version,
)
from roadnetwork.processing.database import CreateDatabaseStructure, UpgradeDatabaseStructure
from roadnetwork.processing.provider import Provider
from roadnetwork.processing.tools import (
    createAdministrationProjectFromTemplate,
    get_required_postgis_connection,
)

# This list must not be changed
# as it correspond to the list of tables
# created for the first version
TABLES_FOR_FIRST_VERSION = [
    "edges",
    "editing_sessions",
    "glossary_road_class",
    "markers",
    "metadata",
    "nodes",
    "roads",
    "v_road_without_zero_marker",
]

# Expected list of tables for current version
# Must be changed any time the SQL structure is changed
TABLES_FOR_CURRENT_VERSION = [
    "edges",
    "editing_sessions",
    "glossary_graph_check",
    "glossary_road_class",
    "graph_issues",
    "managed_objects",
    "markers",
    "metadata",
    "nodes",
    "roads",
    "v_managed_objects",
    "v_road_without_zero_marker",
]


def fetch_one(cursor: psycopg.Cursor) -> tuple:
    """Fetch the next row of a cursor, failing the test if there is none.

    :param cursor: The cursor of an executed query
    :return: The fetched row
    """
    row = cursor.fetchone()
    assert row is not None
    return row


def test_processing_create(db_schema: str, db_connection: psycopg.Connection, processing_provider: Provider):
    """Test the processing algorithm for creating the database structure."""

    params = {
        "CONNECTION_NAME": "test",
        "CRS": "EPSG:2154",
        "OVERRIDE": True,
    }

    feedback = LoggerProcessingFeedBack()

    # Run create database structure alg
    alg = f"{processing_provider.id()}:create_database_structure"
    processing_output = processing.run(alg, params, feedback=feedback)
    assert processing_output is not None

    assert processing_output["OUTPUT_STATUS"] == 1
    assert processing_output["OUTPUT_VERSION"] == schema_version()

    # Check the SRID of the edges geometry columns is the same as the one specified in the parameters
    cursor = db_connection.cursor()
    cursor.execute(
        f"""
        SELECT srid
        FROM geometry_columns
        WHERE f_table_schema = '{db_schema}'
        AND f_table_name = 'edges'
        LIMIT 1
        """
    )
    records = cursor.fetchall()
    srid = [r[0] for r in records]
    assert srid == [2154], f"Expected SRID 2154, got {srid}"


def test_upgrade_from(
    db_schema: str,
    db_install_version: int,
    db_connection: psycopg.Connection,
    processing_provider: Provider,
    data: Path,
):
    """Test the algorithms for creating and updating the database structure."""

    current_version = schema_version()

    print("\n::test_upgrade_from::current_version::", current_version)
    print("::test_upgrade_from::db_install_version::", db_install_version)
    print("::test_upgrade_from::available_migrations::", available_migrations())

    assert db_install_version is not None, "This test require at least one available upgrade"
    assert current_version >= db_install_version, (
        "Current schema version cannot be lower than install version"
    )

    # Get the installation dir of the first version
    test_version = 1
    install_dir = data.joinpath(f"install-version-{test_version}", "sql")
    assert install_dir.exists()

    feedback = LoggerProcessingFeedBack()

    # Create the database from the first version
    CreateDatabaseStructure.create_database(
        "test",
        db_schema,
        srid=2154,
        version=test_version,
        override=True,
        install_dir=install_dir,
        feedback=feedback,
    )

    case = unittest.TestCase()

    cursor = db_connection.cursor()

    # Check the list of tables and views from the database
    cursor.execute(
        f"""
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = '{db_schema}'
        ORDER BY table_name
        """
    )
    records = cursor.fetchall()
    result = [r[0] for r in records]

    # Expected tables in the specific version written above at the beginning of the test.
    # DO NOT CHANGE HERE, change below at the end of the test.
    case.assertCountEqual(TABLES_FOR_FIRST_VERSION, result)

    assert result == TABLES_FOR_FIRST_VERSION

    # Check if the version has been written in the metadata table
    sql = f"""
        SELECT me_version
        FROM {db_schema}.metadata
        WHERE me_status = 1
        ORDER BY me_version_date DESC
        LIMIT 1;
    """
    cursor.execute(sql)
    record = cursor.fetchone()
    assert record is not None
    assert int(record[0]) == test_version

    # Run the update database structure alg
    # Since the structure has been created with db_install_version above
    # The expected list of tables
    feedback.pushDebugInfo("Update the database")

    UpgradeDatabaseStructure.upgrade_database(
        "test",
        db_schema,
        run_migrations=True,
        feedback=feedback,
    )
    # Check if the version has been written in the metadata table
    sql = f"""
        SELECT me_version
        FROM {db_schema}.metadata
        WHERE me_status = 1
        ORDER BY me_version_date DESC
        LIMIT 1;
    """
    cursor.execute(sql)
    record = cursor.fetchone()
    assert record is not None
    assert int(record[0]) == current_version

    # Check the list of tables
    cursor.execute(
        f"""
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = '{db_schema}'
        ORDER BY table_name
        """
    )
    records = cursor.fetchall()
    result = [r[0] for r in records]
    case.assertCountEqual(TABLES_FOR_CURRENT_VERSION, result)

    # Close connection
    db_connection.close()


def test_reset_test_data(processing_provider: Provider, data: Path):
    """Reset the test data: vaccum the database and import again the test data"""

    params = {
        "CONNECTION_NAME": "test",
        "CRS": "EPSG:2154",
        "OVERRIDE": True,
    }

    feedback = LoggerProcessingFeedBack()

    # Run create database structure alg
    alg = f"{processing_provider.id()}:create_database_structure"
    processing_output = processing.run(alg, params, feedback=feedback)
    assert processing_output is not None

    assert processing_output["OUTPUT_STATUS"] == 1
    assert processing_output["OUTPUT_VERSION"] == schema_version()

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Remove previous data
    sql = """
    -- schema road_graph
    TRUNCATE road_graph.roads RESTART IDENTITY CASCADE;
    TRUNCATE road_graph.nodes RESTART IDENTITY CASCADE;
    TRUNCATE road_graph.edges RESTART IDENTITY CASCADE;
    TRUNCATE road_graph.markers RESTART IDENTITY CASCADE;
    TRUNCATE road_graph.editing_sessions RESTART IDENTITY CASCADE;
    TRUNCATE road_graph.managed_objects RESTART IDENTITY CASCADE;
    TRUNCATE road_graph.glossary_road_class RESTART IDENTITY CASCADE;
    -- schema road_graph_editing
    TRUNCATE road_graph_editing.roads RESTART IDENTITY CASCADE;
    TRUNCATE road_graph_editing.nodes RESTART IDENTITY CASCADE;
    TRUNCATE road_graph_editing.edges RESTART IDENTITY CASCADE;
    TRUNCATE road_graph_editing.markers RESTART IDENTITY CASCADE;
    TRUNCATE road_graph_editing.editing_sessions RESTART IDENTITY CASCADE;
    TRUNCATE road_graph_editing.managed_objects RESTART IDENTITY CASCADE;
    TRUNCATE road_graph_editing.glossary_road_class RESTART IDENTITY CASCADE;
    """
    try:
        connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # Import tests data
    sql_file = data.joinpath("sql", "test_data.sql")
    with open(sql_file, "r") as f:
        sql = f.read()
        try:
            connection.executeSql(sql)
        except QgsProviderConnectionException as e:
            raise QgsProcessingException(str(e))


def test_create_administration_project(tmp_path: Path):
    """The administration project created for another coordinate reference system than the template
    has this system for the project and the PostgreSQL layers, and extents calculated from the database.
    Only the base map in Lambert 93 keeps its own system."""
    project_file = tmp_path / "admin.qgs"
    crs = QgsCoordinateReferenceSystem("EPSG:5490")
    assert createAdministrationProjectFromTemplate("test", crs, str(project_file))

    # The only mentions of EPSG:2154 are in the Lambert 93 base map
    content = project_file.read_text()
    lines = [line for line in content.splitlines() if "2154" in line]
    assert lines
    base_map_marks = ("PLANIGNV2.L93", "Lambert-93", "<srid>2154", "EPSG:2154</authid>")
    assert all(any(mark in line for mark in base_map_marks) for line in lines), lines
    assert content.count("<authid>EPSG:2154</authid>") == 1
    assert "srid=5490" in content
    assert "<authid>EPSG:5490</authid>" in content

    # Extent of the map: the edges of the test data, transformed into the system of the project
    project = QgsProject()
    assert project.read(str(project_file))
    assert project.crs().authid() == "EPSG:5490"
    extent = project.viewSettings().defaultViewExtent()
    assert not extent.isEmpty()
    assert extent.xMinimum() != 392930.12776692741317675

    # Lizmap configuration
    config = json.loads((tmp_path / "admin.qgs.cfg").read_text())
    assert config["options"]["projection"]["ref"] == "EPSG:5490"
    assert config["options"]["initialExtent"] == pytest.approx(
        [extent.xMinimum(), extent.yMinimum(), extent.xMaximum(), extent.yMaximum()]
    )

    # Variable of the Lizmap module: the edges layer of the project
    edges_layer_id = project.customVariables()["road_network_edges_layer_id"]
    edges_layer = project.mapLayer(edges_layer_id)
    assert edges_layer is not None
    assert edges_layer.name() == "edges"
    assert not [name for name in project.customVariables() if name.startswith("gobs_")]


def test_configure_lizmap_project(processing_provider: Provider):
    """The algorithm Configure the project for Lizmap sets the variables of the Lizmap module,
    adds the virtual field used to sort the roads, and publishes the roads layer in WFS."""
    connection = get_required_postgis_connection("test")
    project = QgsProject.instance()
    layers = {}
    for table in ("edges", "roads"):
        uri = QgsDataSourceUri(connection.uri())
        uri.setDataSource("road_graph", table, "geom" if table == "edges" else "", "", "id")
        layers[table] = QgsVectorLayer(uri.uri(), table, "postgres")
        assert layers[table].isValid()
        project.addMapLayer(layers[table])
    assert layers["roads"].fields().indexOf("road_order") < 0

    try:
        output = processing.run(
            f"{processing_provider.id()}:configure_lizmap_project",
            {
                "EDGES_LAYER": layers["edges"],
                "ROADS_LAYER": layers["roads"],
                "MIN_SCALE": 100000,
                # createFeature, modifyGeometry, deleteFeature
                "MERGE_RIGHTS": [0, 2, 3],
            },
            feedback=LoggerProcessingFeedBack(),
        )
        assert output is not None
        assert output["OUTPUT_STATUS"] == 1

        variables = project.customVariables()
        assert variables["road_network_edges_layer_id"] == layers["edges"].id()
        assert variables["road_network_roads_layer_name"] == "roads"
        assert variables["road_network_roads_order_field"] == "road_order"
        assert variables["road_network_min_scale"] == "100000"
        assert variables["road_network_zoom_scale"] == "2500"
        assert variables["road_network_split_rights"] == "createFeature,modifyGeometry"
        assert variables["road_network_merge_rights"] == "createFeature,modifyGeometry,deleteFeature"

        # Virtual field of the order of the roads, and publication of the roads in WFS
        index = layers["roads"].fields().indexOf("road_order")
        assert index >= 0
        assert layers["roads"].fields().fieldOrigin(index) == Qgis.FieldOrigin.Expression
        wfs_layers, _ = project.readListEntry("WFSLayers", "/")
        assert layers["roads"].id() in wfs_layers
    finally:
        project.removeMapLayers([layer.id() for layer in layers.values()])
        project.setCustomVariables({})
        project.removeEntry("WFSLayers", "/")


def test_create_editing_session(processing_provider: Provider):
    """Test the creation of an editing session and the cloning of data into the road_graph_editing schema."""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Create an editing session
    sql = """
    INSERT INTO road_graph.editing_sessions (
        "id", "label", "author",
        "created_at", "updated_at", "description",
        "status", "unique_code",
        "geom"
    ) VALUES (
        1, 'test editing session', '3liz',
        '2026-03-26T17:38:33.000', '2026-03-26T17:38:33.000', 'For test purpose only',
        'created', 'editing_session_2026_03_26_05_38_33',
        ST_SetSRID(
            ST_GeomFromText(
                'Polygon ((
                    474185.40000000002328306 6896501.90000000037252903,
                    475025 6896180.40000000037252903,
                    475418 6894554.79999999981373549,
                    473595.90000000002328306 6894268.90000000037252903,
                    472577.59999999997671694 6894554.79999999981373549,
                    472684.79999999998835847 6896698.5,
                    474185.40000000002328306 6896501.90000000037252903
                ))'
            ),
            2154
        )
    )
    ;
    """
    try:
        connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # Clone data into the schema road_graph_editing for the created editing session
    params: dict[str, object] = {
        "CONNECTION_NAME": "test",
    }
    alg = f"{processing_provider.id()}:create_editing_session"
    feedback = LoggerProcessingFeedBack()
    processing_output = processing.run(alg, params, feedback=feedback)
    assert processing_output is not None
    assert processing_output["OUTPUT_STATUS"] == 1

    # Check the number of objects in the road_graph_editing schema
    sql = """
        SELECT
            jsonb_array_length(cloned_ids['edges']),
            jsonb_array_length(cloned_ids['nodes']),
            jsonb_array_length(cloned_ids['markers']),
            jsonb_array_length(cloned_ids['roads'])
        FROM road_graph.editing_sessions
        WHERE id = 1
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    stats = None
    for a in data:
        stats = a if a else None
    assert stats is not None
    # Check the number of edges, nodes, markers and roads
    assert (stats[0], stats[1], stats[2], stats[3]) == (165, 206, 326, 5)


def test_editing_session_geometry_cannot_be_updated_after_cloning(rollback_db_connection: psycopg.Connection):
    """The geometry of an editing session cannot be modified if its status is not 'created'.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()
    # The editing sessions of the tests are created with a given id: the sequence is not used
    session_id = 99
    cursor.execute(
        """
        INSERT INTO road_graph.editing_sessions (id, label, author, status, geom)
        VALUES (
            %s, 'test geometry update', 'test', 'cloned',
            ST_Buffer(ST_SetSRID(ST_MakePoint(474000, 6895500), 2154), 100)
        )
        """,
        (session_id,),
    )

    # Forbidden changes, each one run in a savepoint
    forbidden_updates = (
        # geometry modified
        "UPDATE road_graph.editing_sessions SET geom = ST_Buffer(geom, 10) WHERE id = %s",
        # geometry modified and status set back to created in the same query
        "UPDATE road_graph.editing_sessions SET geom = ST_Buffer(geom, 10), status = 'created' WHERE id = %s",
        # geometry removed
        "UPDATE road_graph.editing_sessions SET geom = NULL WHERE id = %s",
    )
    for sql in forbidden_updates:
        with (
            pytest.raises(
                psycopg.errors.RaiseException, match="cannot be updated after data has been cloned"
            ),
            rollback_db_connection.transaction(),
        ):
            cursor.execute(sql, (session_id,))

    # Allowed change: other fields, with the same geometry
    cursor.execute(
        "UPDATE road_graph.editing_sessions SET geom = geom, label = 'new label' WHERE id = %s",
        (session_id,),
    )

    # Allowed change: geometry of an editing session with the status created
    cursor.execute("UPDATE road_graph.editing_sessions SET status = 'created' WHERE id = %s", (session_id,))
    cursor.execute(
        "UPDATE road_graph.editing_sessions SET geom = ST_Buffer(geom, 10) WHERE id = %s",
        (session_id,),
    )


def test_no_orphan_node_when_crossing_several_edges(rollback_db_connection: psycopg.Connection):
    """Draw a new edge crossing several edges: no orphan node must be created.
    The creation of the first crossing node splits the new edge,
    and its parts create the other crossing nodes.
    With this edge, the remaining crossing point of the first loop was 10 cm away from the node created
    by the parts (rounding of the coordinates), and a second node, not linked to any edge, was created.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    sql_count_orphan_nodes = """
        SELECT count(*)
        FROM road_graph_editing.nodes AS n
        WHERE NOT EXISTS (
            SELECT 1
            FROM road_graph_editing.edges AS e
            WHERE n.id IN (e.start_node, e.end_node)
        )
    """

    cursor.execute(sql_count_orphan_nodes)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 0

    cursor.execute("""
        INSERT INTO road_graph_editing.roads (road_code, road_type, road_class)
        VALUES ('T999', 'road', 'Communale')
    """)
    cursor.execute("""
        INSERT INTO road_graph_editing.edges (road_code, geom)
        VALUES (
            'T999',
            ST_GeomFromText('LINESTRING(474107 6895707.3, 474686.5 6895862.6)', 2154)
        )
    """)

    # The new edge is split by the 2 crossing edges
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE road_code = 'T999'")
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 3

    # No orphan node
    cursor.execute(sql_count_orphan_nodes)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 0


def test_split_edge_does_not_cut_existing_bridges(rollback_db_connection: psycopg.Connection):
    """A new edge arriving in the middle of an edge which crosses another edge without node (a bridge):
    the edge is split by the end point of the new edge, but its parts must not create a node at the bridge.
    Before, the parts of the split edges created the nodes at all their intersections,
    which were propagated to the edges crossing them, and so on (e.g. a whole highway interchange).
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # A long edge inside the editing session
    cursor.execute("""
        SELECT e.id, e.road_code
        FROM road_graph_editing.edges AS e
        WHERE ST_Length(e.geom) > 400
        AND ST_Within(
            e.geom,
            (SELECT es.geom FROM road_graph.editing_sessions AS es WHERE es.id = 1)
        )
        ORDER BY e.id
        LIMIT 1
    """)
    row = cursor.fetchone()
    assert row is not None
    edge_id, road_code = row

    cursor.execute("""
        INSERT INTO road_graph_editing.roads (road_code, road_type, road_class) VALUES
        ('T997', 'road', 'Communale'),
        ('T998', 'road', 'Communale')
    """)

    # The bridge: an edge crossing this edge at 30% of its length, without node,
    # inserted with the triggers disabled like imported data
    cursor.execute("SELECT set_config('road.graph.disable.trigger', '1', true)")
    cursor.execute(
        """
        INSERT INTO road_graph_editing.edges (road_code, geom)
        SELECT
            'T997',
            ST_MakeLine(
                ST_Translate(ST_LineInterpolatePoint(geom, 0.3), -30, -30),
                ST_Translate(ST_LineInterpolatePoint(geom, 0.3), 30, 30)
            )
        FROM road_graph_editing.edges
        WHERE id = %s
        """,
        (edge_id,),
    )
    cursor.execute("SELECT set_config('road.graph.disable.trigger', '0', true)")

    cursor.execute(
        """
        SELECT ST_AsText(
            ST_Intersection(
                (SELECT geom FROM road_graph_editing.edges WHERE road_code = 'T997'),
                (SELECT geom FROM road_graph_editing.edges WHERE id = %s)
            )
        )
        """,
        (edge_id,),
    )
    row = cursor.fetchone()
    assert row is not None
    bridge = row[0]
    assert bridge.startswith("POINT")

    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE road_code = %s", (road_code,))
    row = cursor.fetchone()
    assert row is not None
    edges_before = row[0]

    # A new edge arriving in the middle of the edge, at 70% of its length
    cursor.execute(
        """
        INSERT INTO road_graph_editing.edges (road_code, geom)
        SELECT
            'T998',
            ST_MakeLine(
                ST_Translate(ST_LineInterpolatePoint(geom, 0.7), 40, -40),
                ST_LineInterpolatePoint(geom, 0.7)
            )
        FROM road_graph_editing.edges
        WHERE id = %s
        """,
        (edge_id,),
    )

    # The edge has been split by the end point of the new edge
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE road_code = %s", (road_code,))
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == edges_before + 1

    # But no node has been created at the bridge
    cursor.execute(
        """
        SELECT count(*)
        FROM road_graph_editing.nodes
        WHERE ST_DWithin(geom, ST_GeomFromText(%s, 2154), 0.5)
        """,
        (bridge,),
    )
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 0


def test_create_edge(processing_provider: Provider):
    """Test the creation of a new edge in the editing session and the calculation of its attributes"""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Create a new road and a new edges
    sql = """
    INSERT INTO road_graph_editing.roads (road_code, road_type, road_class) VALUES (
        'T001', 'road', 'Départementale'
    )
    ;
    INSERT INTO road_graph_editing.edges (geom, road_code) VALUES (
        ST_SetSRID(
            ST_GeomFromText(
                'LineString (
                    475154 6895454, 475114 6895374, 475085 6895256,
                    475031 6895181, 474873 6895084, 474792 6894903, 474709 6894739
                )'
            ),
            2154
        ),
        'T001'
    )
    ;
    SELECT
        e.id, e.road_code,
        e.start_node, e.end_node,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative
    FROM road_graph_editing.edges AS e
    WHERE e.road_code = 'T001'
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edge = None
    for a in data:
        edge = a if a else None
    assert edge is not None
    # Check the edge data
    assert [edge[0], edge[1]] == [7810, "T001"]

    # Check 2 new nodes have been created
    assert [edge[2], edge[3]] == [5720, 5721]

    # Check the references have been calculated for this new edge
    assert [edge[4], edge[5], edge[6]] == [0, 0.0, 0.0]
    assert [edge[7], edge[8], edge[9]] == [0, 870.88, 870.88]


def test_cut_edge_by_node(processing_provider: Provider):
    """Add a node in the middle of the new edge
    which should cut the new edge in two parts
    and check the attributes of the two new edges"""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)
    sql = """
        INSERT INTO road_graph_editing.nodes (geom) VALUES (
            ST_SetSRID(
                ST_GeomFromText(
                    'POINT (474818.54 6894961.66)'
                ),
                2154
            )
        );
        SELECT
            e.id, e.road_code,
            e.start_node, e.end_node,
            e.start_marker, e.start_abscissa, e.start_cumulative,
            e.end_marker, e.end_abscissa, e.end_cumulative,
            e.previous_edge_id, e.next_edge_id
        FROM road_graph_editing.edges AS e
        WHERE e.road_code = 'T001'
            ORDER BY e.id
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)

    # Check the number of edges for the road
    assert len(edges) == 2
    assert edges is not None

    # edge 1
    assert edges[0] is not None
    # id and road code
    assert [edges[0][0], edges[0][1]] == [7810, "T001"]
    # Check the start and end nodes
    assert [edges[0][2], edges[0][3]] == [5720, 5722]
    # Check the references have been calculated for this edge
    assert [edges[0][4], edges[0][5], edges[0][6]] == [0, 0.0, 0.0]
    assert [edges[0][7], edges[0][8], edges[0][9]] == [0, 622.66, 622.66]
    # Check the previous and next edges ids
    assert [edges[0][10], edges[0][11]] == [None, 7811]

    # edge 2
    assert edges[1] is not None
    # id and road code
    assert [edges[1][0], edges[1][1]] == [7811, "T001"]
    # Check the start and end nodes
    assert [edges[1][2], edges[1][3]] == [5722, 5721]
    # Check the references have been calculated for this edge
    assert [edges[1][4], edges[1][5], edges[1][6]] == [0, 622.66, 622.66]
    assert [edges[1][7], edges[1][8], edges[1][9]] == [0, 870.88, 870.88]
    # Check the previous and next edges ids
    assert [edges[1][10], edges[1][11]] == [7810, None]


def test_cut_first_edge_of_road_without_marker_0(rollback_db_connection: psycopg.Connection):
    """Cut the first edge of a road which does not start with the marker 0
    The road D138B starts at the marker 8 + 243: no marker 0 must be created.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE road_code = 'D138B'")
    row = cursor.fetchone()
    assert row is not None
    edges_before = row[0]

    # Add a node on the first edge of the road, 100 meters from its start
    cursor.execute("""
        WITH first_edge AS (
            SELECT geom
            FROM road_graph_editing.edges
            WHERE road_code = 'D138B'
            AND previous_edge_id IS NULL
        )
        INSERT INTO road_graph_editing.nodes (geom)
        SELECT ST_LineInterpolatePoint(geom, 100 / ST_Length(geom))
        FROM first_edge
    """)

    # The edge has been cut
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE road_code = 'D138B'")
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == edges_before + 1

    # No marker 0 has been created
    cursor.execute("""
        SELECT count(*)
        FROM road_graph_editing.markers
        WHERE road_code = 'D138B' AND code = 0
    """)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 0

    # The references of the first edge still start at the marker 8 + 243
    cursor.execute("""
        SELECT
            start_marker, round(start_abscissa::numeric, 2)::float,
            end_marker, round(end_abscissa::numeric, 2)::float
        FROM road_graph_editing.edges
        WHERE road_code = 'D138B'
        AND previous_edge_id IS NULL
    """)
    row = cursor.fetchone()
    assert row is not None
    assert list(row) == [8, 243, 8, 343.02]


def test_insert_edge_at_the_end_of_a_road(processing_provider: Provider):
    """Insert a new edge at the end of the road T001 and
    check the attributes of the new edge and the previous last edge
    """
    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Insert a new edge at the end (touching) of the last edge
    # specifying the previous edge id
    sql = """
    INSERT INTO road_graph_editing.edges (
        geom, road_code
    ) VALUES (
        ST_SetSRID(
            ST_GeomFromText(
                'LineString (
                    474709 6894739, 474677.14 6894702.57
                )'
            ),
            2154
        ),
        'T001'
    )
    ;
    SELECT
        e.id, e.road_code,
        e.start_node, e.end_node,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative,
        e.previous_edge_id, e.next_edge_id
    FROM road_graph_editing.edges AS e
    WHERE e.road_code = 'T001'
        ORDER BY e.id
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)
    # Check the number of edges for the road
    assert len(edges) == 3

    # Check the previous and next edges ids have been calculated for the new edge
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert [edges[0][10], edges[0][11]] == [None, 7811]
    assert [edges[1][10], edges[1][11]] == [7810, 7812]
    assert [edges[2][10], edges[2][11]] == [7811, None]

    # Check the references have been calculated for all the edges of the road
    assert [edges[0][4], edges[0][5], edges[0][6]] == [0, 0.0, 0.0]
    assert [edges[0][7], edges[0][8], edges[0][9]] == [0, 622.66, 622.66]
    assert [edges[1][4], edges[1][5], edges[1][6]] == [0, 622.66, 622.66]
    assert [edges[1][7], edges[1][8], edges[1][9]] == [0, 870.88, 870.88]
    assert [edges[2][4], edges[2][5], edges[2][6]] == [0, 870.88, 870.88]
    assert [edges[2][7], edges[2][8], edges[2][9]] == [0, 919.28, 919.28]


def test_change_edge_road(processing_provider: Provider):
    """Create a new road and change the middle edge of a road
    to be part of this new road.
    Check the references have been calculated for the modified edge
    and for the remaining edges of the old road
    """

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Create a new road TC002 and change the middle edge of the road T001
    # to be part of this new road
    sql = """
    INSERT INTO road_graph_editing.roads (road_code, road_type, road_class) VALUES (
        'TC002', 'road', 'Communale'
    )
    ;
    UPDATE road_graph_editing.edges
    SET road_code = 'TC002'
    WHERE id = 7811
    ;
    SELECT
        e.id, e.road_code,
        e.start_node, e.end_node,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative,
        e.previous_edge_id, e.next_edge_id
    FROM road_graph_editing.edges AS e
    WHERE e.road_code IN ('T001', 'TC002')
        ORDER BY e.id
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)
    # Check the number of edges for the road
    assert len(edges) == 3
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None

    # Check the road code has been updated for the edges
    assert [edges[0][1], edges[1][1], edges[2][1]] == ["T001", "TC002", "T001"]

    # Check the previous and next edges ids have been updated
    assert [edges[0][10], edges[0][11]] == [None, 7812]
    assert [edges[1][10], edges[1][11]] == [None, None]
    assert [edges[2][10], edges[2][11]] == [7810, None]

    # Check the references have been calculated for all the edges of the road
    assert [edges[0][4], edges[0][5], edges[0][6]] == [0, 0.0, 0.0]
    assert [edges[0][7], edges[0][8], edges[0][9]] == [0, 622.66, 622.66]
    assert [edges[1][4], edges[1][5], edges[1][6]] == [0, 0.0, 0.0]
    assert [edges[1][7], edges[1][8], edges[1][9]] == [0, 248.21, 248.21]
    assert [edges[2][4], edges[2][5], edges[2][6]] == [0, 622.66, 622.66]
    assert [edges[2][7], edges[2][8], edges[2][9]] == [0, 671.07, 671.07]


def test_update_edge_and_cross_other_edge(processing_provider: Provider):
    """Update the geometry of an edge to cross another edge of anoter road
    Check the edge is cut in two edges and the attributes of the new edges and of the crossed edge are updated
    """

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Update the last edge and cut the road D138 in two edges
    sql = """
    UPDATE road_graph_editing.edges
    SET geom = ST_SetSRID(
        ST_GeomFromText(
            'LineString (
                474709 6894739, 474677.14 6894702.57, 474588.48 6894552.78
            )'
        ),
        2154
    )
    WHERE id = 7812
    ;
    SELECT
        e.id, e.road_code,
        e.start_node, e.end_node,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative,
        e.previous_edge_id, e.next_edge_id
    FROM road_graph_editing.edges AS e
    WHERE e.road_code = 'T001'
    AND e.id >= 7812
    ORDER BY e.id
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)
    # Check the number of edges for the road
    assert len(edges) == 2
    assert edges[0] is not None
    assert edges[1] is not None

    # Check the previous and next edges ids have been updated
    assert [edges[0][10], edges[0][11]] == [7810, 7814]

    # Check the references have been calculated for all the edges of the road
    assert [edges[0][4], edges[0][5], edges[0][6]] == [0, 622.66, 622.66]
    assert [edges[0][7], edges[0][8], edges[0][9]] == [0, 705.01, 705.01]
    assert [edges[1][4], edges[1][5], edges[1][6]] == [0, 705.01, 705.01]
    assert [edges[1][7], edges[1][8], edges[1][9]] == [0, 845.11, 845.11]

    # Check other road has been cut in two edges
    sql = """
    SELECT
            e.id, e.road_code,
            e.start_node, e.end_node,
            e.start_marker, e.start_abscissa, e.start_cumulative,
            e.end_marker, e.end_abscissa, e.end_cumulative,
            e.previous_edge_id, e.next_edge_id

    FROM road_graph_editing.edges AS e
    WHERE
    road_code IN ('D138')
    AND (SELECT a.end_node FROM road_graph_editing.edges AS a WHERE a.id = 7812) IN (e.start_node, e.end_node)
    ORDER BY id
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)
    # Check the number of edges for the road
    assert len(edges) == 2
    assert edges[0] is not None
    assert edges[1] is not None

    # Check the previous and next edges ids have been updated
    assert [edges[0][10], edges[0][11]] == [3529, 7813]
    assert [edges[1][10], edges[1][11]] == [861, 926]

    # Check references
    assert [edges[0][4], edges[0][5], edges[0][6]] == [8, 981.0, 8995.61]  # not changed
    assert [edges[0][7], edges[0][8], edges[0][9]] == [9, 740.81, 9762.14]  # changed
    assert [edges[1][4], edges[1][5], edges[1][6]] == [9, 740.81, 9762.14]  # new edge
    assert [edges[1][7], edges[1][8], edges[1][9]] == [14, 490.62, 14563.99]  # like previous edge


def test_delete_road_edge(processing_provider: Provider):
    """Delete an edge of a road and test consequences"""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Delete the edge 7812 which is in the middle of the road T001
    sql = """
    DELETE FROM road_graph_editing.edges
    WHERE id = 7812
    ;
    SELECT
        e.id, e.road_code,
        e.start_node, e.end_node,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative,
        e.previous_edge_id, e.next_edge_id
    FROM road_graph_editing.edges AS e
    WHERE e.road_code = 'T001'
    ORDER BY e.id
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)
    # Check the number of edges for the road
    assert len(edges) == 2
    assert edges[0] is not None
    assert edges[1] is not None
    # Check the edges ids
    assert [edges[0][0], edges[1][0]] == [7810, 7814]
    # Check the previous and next edges ids have been updated
    assert [edges[0][10], edges[0][11]] == [None, 7814]
    assert [edges[1][10], edges[1][11]] == [7810, None]
    # Check the start and end nodes
    assert [edges[0][2], edges[0][3]] == [5720, 5722]
    assert [edges[1][2], edges[1][3]] == [5724, 5723]
    # Check the references have been calculated for all the edges of the road
    assert [edges[0][4], edges[0][5], edges[0][6]] == [0, 0.0, 0.0]
    assert [edges[0][7], edges[0][8], edges[0][9]] == [0, 622.66, 622.66]
    assert [edges[1][4], edges[1][5], edges[1][6]] == [0, 622.66, 622.66]
    assert [edges[1][7], edges[1][8], edges[1][9]] == [0, 762.77, 762.77]


def test_create_roundabout(processing_provider: Provider):
    """Create a roundabout and check the result"""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Create road
    sql = """
    INSERT INTO road_graph_editing.roads (road_code, road_type, road_class) VALUES (
        'R001', 'roundabout', 'Départementale'
    );
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # Get the state of the crossing edges before creating the roundabout
    sql = """
    SELECT
        e.id, e.road_code,
        e.start_node, e.end_node,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative,
        e.previous_edge_id, e.next_edge_id
    FROM road_graph_editing.edges AS e
    WHERE e.road_code IN ('D138', 'D152')
    -- Get the edges of the two roads which are crossing the roundabout
    -- They are around the marker code 8 of the road D138, abscissa 981
    AND ST_DWithin(
        e.geom,
        (
            SELECT geom
            FROM road_graph_editing.markers
            WHERE road_code = 'D138' AND code = 8 AND abscissa BETWEEN 970 AND 990
        ),
        1
    )
    ORDER BY e.road_code, e.start_cumulative
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    edges = []
    for a in data:
        edges.append(a if a else None)

    # Check the number of edges
    assert len(edges) == 4
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert edges[3] is not None

    # Check the references of the crossing edges before creating the roundabout
    assert [edges[0][4], edges[0][5], edges[0][6]] == [8, 243, 8257.66]
    assert [edges[0][7], edges[0][8], edges[0][9]] == [8, 981, 8995.61]
    assert [edges[1][4], edges[1][5], edges[1][6]] == [8, 981, 8995.61]
    assert [edges[1][7], edges[1][8], edges[1][9]] == [9, 740.81, 9762.14]
    assert [edges[2][4], edges[2][5], edges[2][6]] == [4, 153, 4281.04]
    assert [edges[2][7], edges[2][8], edges[2][9]] == [8, 992, 9072.47]
    assert [edges[3][4], edges[3][5], edges[3][6]] == [8, 992, 9072.47]
    assert [edges[3][7], edges[3][8], edges[3][9]] == [9, 668, 9791.14]

    # Create the roundabout with a circle geometry intersecting the two roads D138 and D152
    # as created by the QGIS tool "Add circular feature by center and other point"
    # The run the method finalizing the roundabout creation
    sql = """
    INSERT INTO road_graph_editing.edges (road_code, geom) VALUES (
        'R001',
        ST_SetSRID(
            ST_GeomFromText(
                'LineString (474022.29999999998835847 6895008.47677140217274427, 474022.45580079068895429 6895008.47541926149278879, 474022.61155464593321085 6895008.47136324737221003, 474022.76721464429283515 6895008.4646045807749033, 474022.92273389274487272 6895008.45514529757201672, 474023.07806554064154625 6895008.44298824854195118, 474023.23316279373830184 6895008.42813709657639265, 474023.38797892857110128 6895008.41059631295502186, 474023.54246730625163764 6895008.39037118479609489, 474023.69658138667000458 6895008.36746780294924974, 474023.85027474246453494 6895008.34189306851476431, 474024.00350107299163938 6895008.31365468446165323, 474024.15621421835385263 6895008.2827611593529582, 474024.30836817319504917 6895008.24922179896384478, 474024.4599171006702818 6895008.21304670721292496, 474024.61081534612458199 6895008.1742467824369669, 474024.76101745112100616 6895008.13283371273428202, 474024.91047816659556702 6895008.08881997410207987, 474025.05915246717631817 6895008.04221882577985525, 474025.20699556422187015 6895007.99304430652409792, 474025.3539629194419831 6895007.94131123088300228, 474025.50001025857636705 6895007.88703518267720938, 474025.64509358425857499 6895007.83023251313716173, 474025.78916918981121853 6895007.77092033438384533, 474025.93219367187703028 6895007.70911651384085417, 474026.07412394392304122 6895007.64483967050909996, 474026.21491724898805842 6895007.57810916844755411, 474026.3545311726629734 6895007.5089451102539897, 474026.49292365572182462 6895007.43736833147704601, 474026.63005300710210577 6895007.36340039409697056, 474026.76587791607016698 6895007.28706358280032873, 474026.90035746496869251 6895007.20838089380413294, 474027.03345114132389426 6895007.12737603019922972, 474027.16511885036015883 6895007.04407339449971914, 474027.29532092669978738 6895006.95849808305501938, 474027.42401814647018909 6895006.87067587394267321, 474027.55117173935286701 6895006.78063322603702545, 474027.6767433998757042 6895006.68839726410806179, 474027.80069529911270365 6895006.5939957732334733, 474027.9229900962091051 6895006.49745719414204359, 474028.04359094944084063 6895006.3988106083124876, 474028.1624615274486132 6895006.29808573424816132, 474028.27956602000631392 6895006.1953129144385457, 474028.39486914913868532 6895006.09052310977131128, 474028.50833617930766195 6895005.98374788928776979, 474028.61993292823899537 6895005.87501941900700331, 474028.72962577705038711 6895005.76437045354396105, 474028.83738168037962168 6895005.65183432586491108, 474028.94316817651269957 6895005.53744493890553713, 474029.04695339681347832 6895005.42123675160109997, 474029.14870607573539019 6895005.30324477329850197, 474029.24839555990183726 6895005.1835045488551259, 474029.34599181753583252 6895005.06205215025693178, 474029.4414654474821873 6895004.93892416451126337, 474029.53478768799686804 6895004.81415768712759018, 474029.62593042547814548 6895004.68779030162841082, 474029.71486620284849778 6895004.55986007768660784, 474029.80156822787830606 6895004.43040555436164141, 474029.88601038139313459 6895004.29946573078632355, 474029.96816722489893436 6895004.1670800531283021, 474030.04801400832366198 6895004.03328840248286724, 474030.1255266775842756 6895003.89813108369708061, 474030.20068188180448487 6895003.7616488141939044, 474030.27345698018325493 6895003.62388270907104015, 474030.34383004903793335 6895003.48487427085638046, 474030.41177988814888522 6895003.34466537646949291, 474030.47728602751158178 6895003.20329826418310404, 474030.54032873315736651 6895003.06081552151590586, 474030.60088901326525956 6895002.91726007219403982, 474030.65894862386630848 6895002.7726751621812582, 474030.71449007431510836 6895002.62710434757173061, 474030.76749663252849132 6895002.48059148341417313, 474030.81795233016600832 6895002.33318070601671934, 474030.86584196728654206 6895002.18491642363369465, 474030.91115111688850448 6895002.03584330156445503, 474030.95386612956644967 6895001.88600624911487103, 474030.99397413723636419 6895001.73545040469616652, 474031.03146305726841092 6895001.5842211227864027, 474031.06632159592118114 6895001.43236396368592978, 474031.09853925200877711 6895001.27992467302829027, 474031.1281063198694028 6895001.12694917432963848, 474031.15501389227574691 6895000.9734835522249341, 474031.17925386328715831 6895000.81957403849810362, 474031.20081893051974475 6895000.66526699811220169, 474031.21970259735826403 6895000.51060891803354025, 474031.23589917516801506 6895000.35564638860523701, 474031.24940378457540646 6895000.20042609330266714, 474031.26021235733060166 6895000.04499479196965694, 474031.2683216372388415 6894999.88939930871129036, 474031.27372918144101277 6894999.73368651792407036, 474031.27643336087930948 6894999.57790332939475775, 474031.27643336087930948 6894999.42209667060524225, 474031.27372918144101277 6894999.26631348207592964, 474031.2683216372388415 6894999.11060069128870964, 474031.26021235733060166 6894998.95500520803034306, 474031.24940378457540646 6894998.79957390669733286, 474031.23589917516801506 6894998.64435361139476299, 474031.21970259735826403 6894998.48939108196645975, 474031.20081893051974475 6894998.33473300188779831, 474031.17925386328715831 6894998.18042596150189638, 474031.15501389227574691 6894998.0265164477750659, 474031.1281063198694028 6894997.87305082567036152, 474031.09853925200877711 6894997.72007532697170973, 474031.06632159592118114 6894997.56763603631407022, 474031.03146305726841092 6894997.4157788772135973, 474030.99397413723636419 6894997.26454959530383348, 474030.95386612956644967 6894997.11399375088512897, 474030.91115111688850448 6894996.96415669843554497, 474030.86584196728654206 6894996.81508357636630535, 474030.81795233016600832 6894996.66681929398328066, 474030.76749663252849132 6894996.51940851658582687, 474030.71449007431510836 6894996.37289565242826939, 474030.65894862386630848 6894996.2273248378187418, 474030.60088901326525956 6894996.08273992780596018, 474030.54032873315736651 6894995.93918447848409414, 474030.47728602751158178 6894995.79670173581689596, 474030.41177988814888522 6894995.65533462353050709, 474030.34383004903793335 6894995.51512572914361954, 474030.27345698018325493 6894995.37611729092895985, 474030.20068188180448487 6894995.2383511858060956, 474030.1255266775842756 6894995.10186891630291939, 474030.04801400832366198 6894994.96671159751713276, 474029.96816722489893436 6894994.8329199468716979, 474029.88601038139313459 6894994.70053426921367645, 474029.80156822787830606 6894994.56959444563835859, 474029.71486620284849778 6894994.44013992231339216, 474029.62593042547814548 6894994.31220969837158918, 474029.53478768799686804 6894994.18584231287240982, 474029.4414654474821873 6894994.06107583548873663, 474029.34599181753583252 6894993.93794784974306822, 474029.24839555990183726 6894993.8164954511448741, 474029.14870607573539019 6894993.69675522670149803, 474029.04695339681347832 6894993.57876324839890003, 474028.94316817651269957 6894993.46255506109446287, 474028.83738168037962168 6894993.34816567413508892, 474028.72962577705038711 6894993.23562954645603895, 474028.61993292823899537 6894993.12498058099299669, 474028.50833617930766195 6894993.01625211071223021, 474028.39486914913868532 6894992.90947689022868872, 474028.27956602000631392 6894992.8046870855614543, 474028.1624615274486132 6894992.70191426575183868, 474028.04359094944084063 6894992.6011893916875124, 474027.9229900962091051 6894992.50254280585795641, 474027.80069529911270365 6894992.4060042267665267, 474027.6767433998757042 6894992.31160273589193821, 474027.55117173935286701 6894992.21936677396297455, 474027.42401814647018909 6894992.12932412605732679, 474027.29532092669978738 6894992.04150191694498062, 474027.16511885036015883 6894991.95592660550028086, 474027.03345114132389426 6894991.87262396980077028, 474026.90035746496869251 6894991.79161910619586706, 474026.76587791607016698 6894991.71293641719967127, 474026.63005300710210577 6894991.63659960590302944, 474026.49292365572182462 6894991.56263166852295399, 474026.3545311726629734 6894991.4910548897460103, 474026.21491724898805842 6894991.42189083155244589, 474026.07412394392304122 6894991.35516032949090004, 474025.93219367187703028 6894991.29088348615914583, 474025.78916918981121853 6894991.22907966561615467, 474025.64509358425857499 6894991.16976748686283827, 474025.50001025857636705 6894991.11296481732279062, 474025.3539629194419831 6894991.05868876911699772, 474025.20699556422187015 6894991.00695569347590208, 474025.05915246717631817 6894990.95778117422014475, 474024.91047816659556702 6894990.91118002589792013, 474024.76101745112100616 6894990.86716628726571798, 474024.61081534612458199 6894990.8257532175630331, 474024.4599171006702818 6894990.78695329278707504, 474024.30836817319504917 6894990.75077820103615522, 474024.15621421835385263 6894990.7172388406470418, 474024.00350107299163938 6894990.68634531553834677, 474023.85027474246453494 6894990.65810693148523569, 474023.69658138667000458 6894990.63253219705075026, 474023.54246730625163764 6894990.60962881520390511, 474023.38797892857110128 6894990.58940368704497814, 474023.23316279373830184 6894990.57186290342360735, 474023.07806554064154625 6894990.55701175145804882, 474022.92273389274487272 6894990.54485470242798328, 474022.76721464429283515 6894990.5353954192250967, 474022.61155464593321085 6894990.52863675262778997, 474022.45580079068895429 6894990.52458073850721121, 474022.29999999998835847 6894990.52322859782725573, 474022.14419920928776264 6894990.52458073850721121, 474021.98844535404350609 6894990.52863675262778997, 474021.83278535568388179 6894990.5353954192250967, 474021.67726610723184422 6894990.54485470242798328, 474021.52193445933517069 6894990.55701175145804882, 474021.36683720623841509 6894990.57186290342360735, 474021.21202107140561566 6894990.58940368704497814, 474021.0575326937250793 6894990.60962881520390511, 474020.90341861330671236 6894990.63253219705075026, 474020.749725257512182 6894990.65810693148523569, 474020.59649892698507756 6894990.68634531553834677, 474020.44378578162286431 6894990.7172388406470418, 474020.29163182678166777 6894990.75077820103615522, 474020.14008289930643514 6894990.78695329278707504, 474019.98918465385213494 6894990.8257532175630331, 474019.83898254885571077 6894990.86716628726571798, 474019.68952183338114992 6894990.91118002589792013, 474019.54084753280039877 6894990.95778117422014475, 474019.39300443575484678 6894991.00695569347590208, 474019.24603708053473383 6894991.05868876911699772, 474019.09998974140034989 6894991.11296481732279062, 474018.95490641571814194 6894991.16976748686283827, 474018.81083081016549841 6894991.22907966561615467, 474018.66780632809968665 6894991.29088348615914583, 474018.52587605605367571 6894991.35516032949090004, 474018.38508275098865852 6894991.42189083155244589, 474018.24546882731374353 6894991.4910548897460103, 474018.10707634425489232 6894991.56263166852295399, 474017.96994699287461117 6894991.63659960590302944, 474017.83412208390654996 6894991.71293641719967127, 474017.69964253500802442 6894991.79161910619586706, 474017.56654885865282267 6894991.87262396980077028, 474017.4348811496165581 6894991.95592660550028086, 474017.30467907327692956 6894992.04150191694498062, 474017.17598185350652784 6894992.12932412605732679, 474017.04882826062384993 6894992.21936677396297455, 474016.92325660010101274 6894992.31160273589193821, 474016.79930470086401328 6894992.4060042267665267, 474016.67700990376761183 6894992.50254280585795641, 474016.5564090505358763 6894992.6011893916875124, 474016.43753847252810374 6894992.70191426575183868, 474016.32043397997040302 6894992.8046870855614543, 474016.20513085083803162 6894992.90947689022868872, 474016.09166382066905499 6894993.01625211071223021, 474015.98006707173772156 6894993.12498058099299669, 474015.87037422292632982 6894993.23562954645603895, 474015.76261831959709525 6894993.34816567413508892, 474015.65683182346401736 6894993.46255506109446287, 474015.55304660316323861 6894993.57876324839890003, 474015.45129392424132675 6894993.69675522670149803, 474015.35160444007487968 6894993.8164954511448741, 474015.25400818244088441 6894993.93794784974306822, 474015.15853455249452963 6894994.06107583548873663, 474015.06521231197984889 6894994.18584231287240982, 474014.97406957449857146 6894994.31220969837158918, 474014.88513379712821916 6894994.44013992231339216, 474014.79843177209841087 6894994.56959444563835859, 474014.71398961858358234 6894994.70053426921367645, 474014.63183277507778257 6894994.8329199468716979, 474014.55198599165305495 6894994.96671159751713276, 474014.47447332239244133 6894995.10186891630291939, 474014.39931811817223206 6894995.2383511858060956, 474014.32654301979346201 6894995.37611729092895985, 474014.25616995093878359 6894995.51512572914361954, 474014.18822011182783172 6894995.65533462353050709, 474014.12271397246513516 6894995.79670173581689596, 474014.05967126681935042 6894995.93918447848409414, 474013.99911098671145737 6894996.08273992780596018, 474013.94105137611040846 6894996.2273248378187418, 474013.88550992566160858 6894996.37289565242826939, 474013.83250336744822562 6894996.51940851658582687, 474013.78204766981070861 6894996.66681929398328066, 474013.73415803269017488 6894996.81508357636630535, 474013.68884888308821246 6894996.96415669843554497, 474013.64613387041026726 6894997.11399375088512897, 474013.60602586274035275 6894997.26454959530383348, 474013.56853694270830601 6894997.4157788772135973, 474013.53367840405553579 6894997.56763603631407022, 474013.50146074796793982 6894997.72007532697170973, 474013.47189368010731414 6894997.87305082567036152, 474013.44498610770097002 6894998.0265164477750659, 474013.42074613668955863 6894998.18042596150189638, 474013.39918106945697218 6894998.33473300188779831, 474013.38029740261845291 6894998.48939108196645975, 474013.36410082480870187 6894998.64435361139476299, 474013.35059621540131047 6894998.79957390669733286, 474013.33978764264611527 6894998.95500520803034306, 474013.33167836273787543 6894999.11060069128870964, 474013.32627081853570417 6894999.26631348207592964, 474013.32356663909740746 6894999.42209667060524225, 474013.32356663909740746 6894999.57790332939475775, 474013.32627081853570417 6894999.73368651792407036, 474013.33167836273787543 6894999.88939930871129036, 474013.33978764264611527 6895000.04499479196965694, 474013.35059621540131047 6895000.20042609330266714, 474013.36410082480870187 6895000.35564638860523701, 474013.38029740261845291 6895000.51060891803354025, 474013.39918106945697218 6895000.66526699811220169, 474013.42074613668955863 6895000.81957403849810362, 474013.44498610770097002 6895000.9734835522249341, 474013.47189368010731414 6895001.12694917432963848, 474013.50146074796793982 6895001.27992467302829027, 474013.53367840405553579 6895001.43236396368592978, 474013.56853694270830601 6895001.5842211227864027, 474013.60602586274035275 6895001.73545040469616652, 474013.64613387041026726 6895001.88600624911487103, 474013.68884888308821246 6895002.03584330156445503, 474013.73415803269017488 6895002.18491642363369465, 474013.78204766981070861 6895002.33318070601671934, 474013.83250336744822562 6895002.48059148341417313, 474013.88550992566160858 6895002.62710434757173061, 474013.94105137611040846 6895002.7726751621812582, 474013.99911098671145737 6895002.91726007219403982, 474014.05967126681935042 6895003.06081552151590586, 474014.12271397246513516 6895003.20329826418310404, 474014.18822011182783172 6895003.34466537646949291, 474014.25616995093878359 6895003.48487427085638046, 474014.32654301979346201 6895003.62388270907104015, 474014.39931811817223206 6895003.7616488141939044, 474014.47447332239244133 6895003.89813108369708061, 474014.55198599165305495 6895004.03328840248286724, 474014.63183277507778257 6895004.1670800531283021, 474014.71398961858358234 6895004.29946573078632355, 474014.79843177209841087 6895004.43040555436164141, 474014.88513379712821916 6895004.55986007768660784, 474014.97406957449857146 6895004.68779030162841082, 474015.06521231197984889 6895004.81415768712759018, 474015.15853455249452963 6895004.93892416451126337, 474015.25400818244088441 6895005.06205215025693178, 474015.35160444007487968 6895005.1835045488551259, 474015.45129392424132675 6895005.30324477329850197, 474015.55304660316323861 6895005.42123675160109997, 474015.65683182346401736 6895005.53744493890553713, 474015.76261831959709525 6895005.65183432586491108, 474015.87037422292632982 6895005.76437045354396105, 474015.98006707173772156 6895005.87501941900700331, 474016.09166382066905499 6895005.98374788928776979, 474016.20513085083803162 6895006.09052310977131128, 474016.32043397997040302 6895006.1953129144385457, 474016.43753847252810374 6895006.29808573424816132, 474016.5564090505358763 6895006.3988106083124876, 474016.67700990376761183 6895006.49745719414204359, 474016.79930470086401328 6895006.5939957732334733, 474016.92325660010101274 6895006.68839726410806179, 474017.04882826062384993 6895006.78063322603702545, 474017.17598185350652784 6895006.87067587394267321, 474017.30467907327692956 6895006.95849808305501938, 474017.4348811496165581 6895007.04407339449971914, 474017.56654885865282267 6895007.12737603019922972, 474017.69964253500802442 6895007.20838089380413294, 474017.83412208390654996 6895007.28706358280032873, 474017.96994699287461117 6895007.36340039409697056, 474018.10707634425489232 6895007.43736833147704601, 474018.24546882731374353 6895007.5089451102539897, 474018.38508275098865852 6895007.57810916844755411, 474018.52587605605367571 6895007.64483967050909996, 474018.66780632809968665 6895007.70911651384085417, 474018.81083081016549841 6895007.77092033438384533, 474018.95490641571814194 6895007.83023251313716173, 474019.09998974140034989 6895007.88703518267720938, 474019.24603708053473383 6895007.94131123088300228, 474019.39300443575484678 6895007.99304430652409792, 474019.54084753280039877 6895008.04221882577985525, 474019.68952183338114992 6895008.08881997410207987, 474019.83898254885571077 6895008.13283371273428202, 474019.98918465385213494 6895008.1742467824369669, 474020.14008289930643514 6895008.21304670721292496, 474020.29163182678166777 6895008.24922179896384478, 474020.44378578162286431 6895008.2827611593529582, 474020.59649892698507756 6895008.31365468446165323, 474020.749725257512182 6895008.34189306851476431, 474020.90341861330671236 6895008.36746780294924974, 474021.0575326937250793 6895008.39037118479609489, 474021.21202107140561566 6895008.41059631295502186, 474021.36683720623841509 6895008.42813709657639265, 474021.52193445933517069 6895008.44298824854195118, 474021.67726610723184422 6895008.45514529757201672, 474021.83278535568388179 6895008.4646045807749033, 474021.98844535404350609 6895008.47136324737221003, 474022.14419920928776264 6895008.47541926149278879, 474022.29999999998835847 6895008.47677140217274427)'
            ),
            2154
        )
    )
    ;
    SELECT road_graph_editing.clean_digitized_roundabout('R001') AS returned_result
    ;
    SELECT
        e.id, e.road_code,
        e.start_node, e.end_node,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative,
        e.previous_edge_id, e.next_edge_id
    FROM road_graph_editing.edges AS e
    WHERE e.road_code IN ('D138', 'D152')
    AND ST_Intersects(
        e.geom,
        (SELECT ST_Collect(geom) FROM road_graph_editing.edges WHERE road_code = 'R001')
    )
    ORDER BY e.road_code, e.start_cumulative
    ;
    """  # noqa: E501
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    edges = []
    for a in data:
        edges.append(a if a else None)

    # Check the number of edges
    assert len(edges) == 4
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert edges[3] is not None

    # Check the ids
    assert [edges[0][0], edges[1][0], edges[2][0], edges[3][0]] == [3529, 7818, 862, 7816]

    # Check the references of the edges
    assert list(edges[0][4:10]) == [8, 243, 8257.66, 8, 971.93, 8986.59]
    assert list(edges[1][4:10]) == [8, 981, 8986.59, 9, 740.81, 9744.13]
    assert list(edges[2][4:10]) == [4, 153, 4281.04, 8, 983, 9063.46]
    assert list(edges[3][4:10]) == [8, 992, 9063.46, 9, 668, 9773.13]

    # Check the marker 0 has been created
    sql = """
    SELECT
        id, road_code, code, abscissa,
        Round(ST_X(geom)::numeric, 1),
        Round(ST_Y(geom)::numeric, 1)
    FROM road_graph_editing.markers
    WHERE road_code  = 'R001'
    AND code = 0
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    markers = []
    for a in data:
        markers.append(a if a else None)
    assert len(markers) == 1
    assert markers is not None
    assert markers[0] is not None
    assert markers[0][1] == "R001"
    assert markers[0][2] == 0
    assert markers[0][3] == 0
    assert markers[0][4] == 474017.3
    assert markers[0][5] == 6895007.0

    # Test the edges data of the newly created roundabout
    sql = """
    SELECT
        id, road_code,
        start_node, end_node,
        start_marker, start_abscissa, start_cumulative,
        end_marker, end_abscissa, end_cumulative,
        previous_edge_id, next_edge_id
    FROM road_graph_editing.edges
    WHERE road_code = 'R001'
    ORDER BY start_cumulative
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)
    assert len(edges) == 4
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert edges[3] is not None

    # Check the ids of the edges of the roundabout
    assert [edges[0][0], edges[1][0], edges[2][0], edges[3][0]] == [7820, 7821, 7817, 7815]

    # Check the references of the edges of the roundabout
    assert [edges[0][4], edges[0][5], edges[0][6]] == [0, 0, 0]
    assert [edges[0][7], edges[0][8], edges[0][9]] == [0, 22.45, 22.45]
    assert [edges[1][4], edges[1][5], edges[1][6]] == [0, 22.45, 22.45]
    assert [edges[1][7], edges[1][8], edges[1][9]] == [0, 30.52, 30.52]
    assert [edges[2][4], edges[2][5], edges[2][6]] == [0, 30.52, 30.52]
    assert [edges[2][7], edges[2][8], edges[2][9]] == [0, 51.18, 51.18]
    assert [edges[3][4], edges[3][5], edges[3][6]] == [0, 51.18, 51.18]
    assert [edges[3][7], edges[3][8], edges[3][9]] == [0, 56.46, 56.46]

    # Check previous_edge_id and next_edge_id of the roundabout edges
    assert [edges[0][10], edges[0][11]] == [None, 7821]
    assert [edges[1][10], edges[1][11]] == [7820, 7817]
    assert [edges[2][10], edges[2][11]] == [7821, 7815]
    assert [edges[3][10], edges[3][11]] == [7817, None]


def test_roundabout_keeps_not_cut_edges(rollback_db_connection: psycopg.Connection):
    """Finalizing a roundabout deletes the edges of the other roads inside it, except the edges
    marked as not to be cut at the intersections, which are at another level.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Road of the roundabout, and the crossing of the roads D138 and D152 used by test_create_roundabout
    cursor.execute("""
        INSERT INTO road_graph.roads (road_code, road_type, road_class)
        VALUES ('R003', 'roundabout', 'Départementale'), ('R004', 'road', 'Départementale')
    """)
    cursor.execute("""
        SELECT geom
        FROM road_graph.markers
        WHERE road_code = 'D138' AND code = 8 AND abscissa BETWEEN 970 AND 990
    """)
    crossing = fetch_one(cursor)[0]

    # Two short edges entirely inside the future roundabout, one of them not to be cut, without the triggers
    cursor.execute("SET LOCAL road.graph.disable.trigger = '1'")
    cursor.execute(
        """
        INSERT INTO road_graph.edges (road_code, no_intersection_cutting, geom)
        SELECT 'R004', v.not_cut, ST_MakeLine(ST_Translate(p.geom, -4, v.dy), ST_Translate(p.geom, 4, v.dy))
        FROM (SELECT %s::geometry AS geom) AS p, (VALUES (True, 6), (False, -6)) AS v(not_cut, dy)
        RETURNING id, no_intersection_cutting
        """,
        (crossing,),
    )
    inside_ids = {row[1]: row[0] for row in cursor.fetchall()}
    cursor.execute("SET LOCAL road.graph.disable.trigger = '0'")

    # Roundabout around the crossing, then finalized
    cursor.execute(
        """
        INSERT INTO road_graph.edges (road_code, geom)
        VALUES ('R003', ST_ExteriorRing(ST_Buffer(%s::geometry, 15)))
        """,
        (crossing,),
    )
    cursor.execute("SELECT road_graph.clean_digitized_roundabout('R003')")
    assert fetch_one(cursor)[0] is True

    # The edge not to be cut is kept, the other one is deleted
    cursor.execute(
        "SELECT id FROM road_graph.edges WHERE id = ANY(%s) ORDER BY id",
        (list(inside_ids.values()),),
    )
    assert [row[0] for row in cursor.fetchall()] == [inside_ids[True]]


def test_roundabout_not_connected(rollback_db_connection: psycopg.Connection):
    """The roundabout cannot be finalized if its circle is not cut by any edge:
    the error gives the edges crossing it which are marked as not connected (no_intersection_cutting).
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Road of the roundabout, and the crossing of the roads D138 and D152 used by test_create_roundabout
    cursor.execute("""
        INSERT INTO road_graph.roads (road_code, road_type, road_class)
        VALUES ('R002', 'roundabout', 'Départementale')
    """)
    cursor.execute("""
        SELECT geom
        FROM road_graph.markers
        WHERE road_code = 'D138' AND code = 8 AND abscissa BETWEEN 970 AND 990
    """)
    crossing = fetch_one(cursor)[0]

    # The edges crossing the circle are marked as not connected, so they are not cut by it
    cursor.execute(
        """
        UPDATE road_graph.edges
        SET no_intersection_cutting = True
        WHERE ST_DWithin(geom, %s::geometry, 20)
        RETURNING id
        """,
        (crossing,),
    )
    marked_ids = sorted(row[0] for row in cursor.fetchall())
    assert len(marked_ids) == 4
    cursor.execute(
        """
        INSERT INTO road_graph.edges (road_code, geom)
        VALUES ('R002', ST_ExteriorRing(ST_Buffer(%s::geometry, 10)))
        """,
        (crossing,),
    )
    with pytest.raises(
        psycopg.errors.RaiseException,
        match="The roundabout R002 is not connected to any other road.* The edges {} cross it".format(
            ", ".join(str(i) for i in marked_ids)
        ),
    ):
        cursor.execute("SELECT road_graph.clean_digitized_roundabout('R002')")
    rollback_db_connection.rollback()

    # Circle crossing no road at all
    cursor.execute("""
        INSERT INTO road_graph.roads (road_code, road_type, road_class)
        VALUES ('R002', 'roundabout', 'Départementale')
    """)
    cursor.execute("""
        INSERT INTO road_graph.edges (road_code, geom)
        SELECT 'R002', ST_ExteriorRing(ST_Buffer(ST_Translate(ST_Centroid(ST_Extent(geom)), 0, 100000), 10))
        FROM road_graph.edges
    """)
    with pytest.raises(psycopg.errors.RaiseException, match="Draw the circle again so that it crosses"):
        cursor.execute("SELECT road_graph.clean_digitized_roundabout('R002')")


def test_roundabouts_virtual_markers(rollback_db_connection: psycopg.Connection):
    """Two roundabouts created on the road D138 between the same markers: the virtual markers created
    at their exits keep the abscissas the road had before the roundabouts.
    The roundabouts are processed in the order of the road, whatever the order of the given list.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Points of the road D138 at the abscissas 400 and 600 of the marker 8 (roundabouts),
    # and 800 (point after the roundabouts, before the next marker)
    cursor.execute("""
        CREATE TEMPORARY TABLE test_points ON COMMIT DROP AS
        SELECT
            v.abscissa,
            ST_SetSRID(
                ST_GeomFromGeoJSON(
                    road_graph.get_road_point_from_reference('D138', 8, v.abscissa, 0, 'right')->'geom'
                ),
                2154
            ) AS geom
        FROM (VALUES (400::real), (600::real), (800::real)) AS v(abscissa)
    """)

    # Roundabouts around the points 400 and 600
    cursor.execute("""
        INSERT INTO road_graph.roads (road_code, road_type, road_class)
        VALUES ('R005', 'roundabout', 'Départementale'), ('R006', 'roundabout', 'Départementale')
    """)
    cursor.execute("""
        INSERT INTO road_graph.edges (road_code, geom)
        SELECT v.road_code, ST_ExteriorRing(ST_Buffer(p.geom, v.radius))
        FROM test_points AS p
        JOIN (VALUES ('R005', 400::real, 15), ('R006', 600::real, 20)) AS v(road_code, abscissa, radius)
            ON v.abscissa = p.abscissa
        ORDER BY v.road_code
    """)
    cursor.execute("SELECT road_graph.clean_digitized_roundabout('R005')")
    cursor.execute("SELECT road_graph.clean_digitized_roundabout('R006')")

    # The length of the road inside the roundabouts is lost: about 70 m
    sql_reference = """
        SELECT
            (r.ref->>'marker_code')::integer,
            (r.ref->>'abscissa')::real,
            (r.ref->>'cumulative')::real
        FROM test_points AS p
        CROSS JOIN LATERAL (SELECT road_graph.get_reference_from_point(p.geom, 'D138') AS ref) AS r
        WHERE p.abscissa = 800
    """
    cursor.execute(sql_reference)
    assert fetch_one(cursor) == (8, 730.03, 8744.69)

    # Virtual markers at the exits, the list being given from downstream to upstream
    sql = """
        SELECT
            roundabout_code, road_code, entry_marker, entry_abscissa, length,
            marker_code, marker_abscissa, status, marker_id IS NOT NULL
        FROM road_graph.create_all_roundabouts_virtual_markers(ARRAY['R006', 'R005'])
    """
    cursor.execute(sql)
    assert cursor.fetchall() == [
        ("R005", "D138", 8, 385.01, 30.0, 8, 415.01, "created", True),
        ("R006", "D138", 8, 579.98, 39.83, 8, 619.81, "created", True),
    ]

    # The created markers are virtual, at the start of the edges leaving the roundabouts
    cursor.execute("""
        SELECT m.code, m.abscissa, m.is_virtual, e.start_marker, e.start_abscissa
        FROM road_graph.markers AS m
        JOIN road_graph.edges AS e
            ON e.road_code = m.road_code
            AND ST_Equals(ST_StartPoint(e.geom), m.geom)
        WHERE m.road_code = 'D138'
        AND m.code = 8
        AND m.abscissa IN (415.01, 619.81)
        ORDER BY m.abscissa
    """)
    assert cursor.fetchall() == [(8, 415.01, True, 8, 415.01), (8, 619.81, True, 8, 619.81)]

    # The point after the roundabouts gets back its abscissa (straight line inside the roundabouts),
    # and its cumulative length does not change
    cursor.execute(sql_reference)
    assert fetch_one(cursor) == (8, 799.87, 8744.69)

    # Nothing to do the second time: the markers are at the exits
    cursor.execute("""
        SELECT roundabout_code, status
        FROM road_graph.create_all_roundabouts_virtual_markers(ARRAY['R005', 'R006'])
    """)
    assert cursor.fetchall() == [("R005", "marker_at_exit"), ("R006", "marker_at_exit")]

    # A road which is not a roundabout is refused
    with pytest.raises(psycopg.errors.RaiseException, match="The road D138 is not a roundabout"):
        cursor.execute("SELECT * FROM road_graph.create_roundabout_virtual_markers('D138')")


def test_roundabout_virtual_markers_with_marker_inside(rollback_db_connection: psycopg.Connection):
    """With the setting road.graph.roundabout.virtual.markers, finalizing a roundabout creates
    the virtual markers at the exits of the roads crossing it. The roads D138 and D152 have a virtual marker
    at their crossing, inside the roundabout: the abscissa of the exit continues from this marker.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Roundabout around the crossing of the roads D138 and D152, at the marker 8 of D138, abscissa 981
    cursor.execute("""
        INSERT INTO road_graph.roads (road_code, road_type, road_class)
        VALUES ('R007', 'roundabout', 'Départementale')
    """)
    cursor.execute("""
        INSERT INTO road_graph.edges (road_code, geom)
        SELECT 'R007', ST_ExteriorRing(ST_Buffer(geom, 15))
        FROM road_graph.markers
        WHERE road_code = 'D138' AND code = 8 AND abscissa = 981
    """)
    cursor.execute("SET LOCAL road.graph.roundabout.virtual.markers = 'yes'")
    cursor.execute("SELECT road_graph.clean_digitized_roundabout('R007')")
    assert fetch_one(cursor)[0] is True

    # References of the entries and exits: the exits start after the markers inside the roundabout
    cursor.execute("""
        SELECT
            c.road_code, a.end_marker, a.end_abscissa, b.start_marker, b.start_abscissa,
            m.code, m.abscissa, m.is_virtual
        FROM road_graph.get_roundabout_crossings(ARRAY['R007']) AS c
        JOIN road_graph.edges AS a
            ON a.id = c.entry_edge_id
        JOIN road_graph.edges AS b
            ON b.id = c.exit_edge_id
        LEFT JOIN road_graph.markers AS m
            ON m.road_code = c.road_code
            AND ST_Equals(m.geom, ST_StartPoint(b.geom))
        ORDER BY c.road_code
    """)
    assert cursor.fetchall() == [
        ("D138", 8, 965.88, 8, 995.82, 8, 995.82, True),
        ("D152", 8, 977.09, 8, 1006.91, 8, 1006.91, True),
    ]


def test_move_road_marker():
    """Move a marker and see if the edges are correctly updated."""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Get the edges data before moving the marker
    sql = """
    SELECT
        e.id,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative
    FROM road_graph_editing.edges AS e
    WHERE road_code IN ('D138')
    AND start_cumulative > 7930
    ORDER BY start_cumulative
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    edges = []
    for a in data:
        edges.append(a if a else None)
    assert len(edges) == 7
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert edges[3] is not None
    assert edges[4] is not None
    assert edges[5] is not None
    assert edges[6] is not None

    # Check the references of the edges before moving the marker
    assert list(edges[0][1:7]) == [7, 837.0, 7930.97, 8, 243.0, 8257.66]
    assert list(edges[1][1:7]) == [8, 243.0, 8257.66, 8, 971.93, 8986.59]
    assert list(edges[2][1:7]) == [8, 981.0, 8986.59, 9, 740.81, 9744.13]
    assert list(edges[3][1:7]) == [9, 740.81, 9744.13, 14, 490.62, 14545.98]

    # Move the marker 8 of the road D138 by 60 meters southwards
    sql_update = """
    UPDATE road_graph_editing.markers
    SET geom = ST_Translate(geom, 0, -60)
    WHERE road_code = 'D138' AND code = 8 AND abscissa = 0.0
    ;
    """
    try:
        data = connection.executeSql(sql_update)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # Get the edges data after moving the marker
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    edges = []
    for a in data:
        edges.append(a if a else None)

    assert len(edges) == 7
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert edges[3] is not None
    assert edges[4] is not None
    assert edges[5] is not None
    assert edges[6] is not None

    # Check the references of the edges after moving the marker [7, 837.0, 7930.97, 8, 243.0, 8257.66]
    assert list(edges[0][1:7]) == [7, 837.0, 7930.97, 8, 243.0, 8257.66]
    assert list(edges[1][1:7]) == [8, 243.0, 8257.66, 8, 971.93, 8986.59]
    assert list(edges[2][1:7]) == [8, 981.0, 8986.59, 9, 740.81, 9744.13]
    assert list(edges[3][1:7]) == [9, 740.81, 9744.13, 14, 490.62, 14545.98]


def test_delete_road_marker():
    """Delete markers of a road and see if the edges are correctly updated."""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Delete markers 8, 16 and 19 of the road D138
    sql_delete = """
    DELETE FROM road_graph_editing.markers
    WHERE road_code = 'D138' AND code IN (8, 16, 19)
    ;
    """
    try:
        data = connection.executeSql(sql_delete)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # Get the edges data after deleting the markers
    sql = """
    SELECT
        e.id,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative
    FROM road_graph_editing.edges AS e
    WHERE road_code IN ('D138')
    AND start_cumulative > 7930
    ORDER BY start_cumulative
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)
    assert len(edges) == 7
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert edges[3] is not None
    assert edges[4] is not None
    assert edges[5] is not None
    assert edges[6] is not None

    # Check the references of the edges after deleting the markers
    assert list(edges[0][1:7]) == [7, 837.0, 7930.97, 7, 1163.69, 8257.66]
    assert list(edges[1][1:7]) == [7, 1163.69, 8257.66, 7, 1892.62, 8986.59]
    assert list(edges[2][1:7]) == [7, 1892.62, 8986.59, 9, 740.81, 9744.13]
    assert list(edges[3][1:7]) == [9, 740.81, 9744.13, 14, 490.62, 14545.98]
    assert list(edges[4][1:7]) == [14, 491.0, 14545.98, 15, 1806.29, 16856.83]
    assert list(edges[5][1:7]) == [15, 1806.29, 16856.83, 15, 1840.55, 16891.09]
    assert list(edges[6][1:7]) == [15, 1840.55, 16891.09, 18, 1341.55, 19428.55]


def test_add_road_marker():
    """
    Add a marker and see if the edges are correctly updated.
    """

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Get the edges data before moving the marker
    sql = """
    SELECT
        e.id,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative
    FROM road_graph_editing.edges AS e
    WHERE road_code IN ('D138')
    AND start_cumulative > 7930
    ORDER BY start_cumulative
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    edges = []
    for a in data:
        edges.append(a if a else None)
    assert len(edges) == 7
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert edges[3] is not None

    # Check the references of the edges before adding the marker
    assert list(edges[0][1:7]) == [7, 837.0, 7930.97, 7, 1163.69, 8257.66]
    assert list(edges[1][1:7]) == [7, 1163.69, 8257.66, 7, 1892.62, 8986.59]
    assert list(edges[2][1:7]) == [7, 1892.62, 8986.59, 9, 740.81, 9744.13]
    assert list(edges[3][1:7]) == [9, 740.81, 9744.13, 14, 490.62, 14545.98]

    # Add the marker 8 for the road D138
    sql_insert = """
    INSERT INTO road_graph_editing.markers (geom, road_code, code, abscissa) VALUES (
        ST_SetSRID(
            ST_GeomFromText(
                'POINT (473524 6895644)'
            ),
            2154
        ),
        'D138', 8, 0
    )
    ;
    """
    try:
        data = connection.executeSql(sql_insert)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # Get the edges data after adding the marker
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    edges = []
    for a in data:
        edges.append(a if a else None)

    assert len(edges) == 7
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert edges[3] is not None

    # Check the references of the edges after adding the marker
    assert list(edges[0][1:7]) == [7, 837.0, 7930.97, 8, 202.8, 8257.66]
    assert list(edges[1][1:7]) == [8, 202.8, 8257.66, 8, 931.73, 8986.59]
    assert list(edges[2][1:7]) == [8, 931.73, 8986.59, 9, 740.81, 9744.13]
    assert list(edges[3][1:7]) == [9, 740.81, 9744.13, 14, 490.62, 14545.98]


def test_delete_road_edge_which_ends_on_roundabout_marker_0(processing_provider: Provider):
    """Delete an edge which ends on the marker 0 of a roundabout"""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Check the values of the edges of the road R001
    sql = """
    SELECT
            e.id,
            e.start_marker, e.start_abscissa, e.start_cumulative,
            e.end_marker, e.end_abscissa, e.end_cumulative
    FROM road_graph_editing.edges AS e
    WHERE road_code IN ('R001')
    ORDER BY start_cumulative
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)

    assert len(edges) == 4
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None
    assert edges[3] is not None

    # Check the references of the edges before deleting the edge
    assert list(edges[0][1:7]) == [0, 0, 0, 0, 22.45, 22.45]
    assert list(edges[1][1:7]) == [0, 22.45, 22.45, 0, 30.52, 30.52]
    assert list(edges[2][1:7]) == [0, 30.52, 30.52, 0, 51.18, 51.18]
    assert list(edges[3][1:7]) == [0, 51.18, 51.18, 0, 56.46, 56.46]

    # Delete the edge of the road D138 which ends on the marker 0 of the roundabout R001
    sql_delete = """
    DELETE FROM road_graph_editing.edges AS e
    WHERE e.road_code = 'D138'
    AND ST_DWithin(
        ST_EndPoint(geom),
        (
            SELECT geom
            FROM road_graph_editing.markers
            WHERE road_code = 'R001' AND code = 0
        ),
        0.10
    )
    ;
    """
    try:
        connection.executeSql(sql_delete)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # Check the values of the edges of the road R001 after deleting the edge
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    edges = []
    for a in data:
        edges.append(a if a else None)

    assert len(edges) == 3
    assert edges[0] is not None
    assert edges[1] is not None
    assert edges[2] is not None

    # Check the references of the edges after deleting the edge
    assert list(edges[0][1:7]) == [0, 0, 0, 0, 27.74, 27.74]
    assert list(edges[1][1:7]) == [0, 27.74, 27.74, 0, 35.8, 35.8]
    assert list(edges[2][1:7]) == [0, 35.8, 35.8, 0, 56.46, 56.46]


def test_no_cutting_of_edges_with_field_no_intersection_cutting():
    """Test that edges are not cut if their z-levels are different."""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Check the number of nodes
    sql_count_nodes = """
    SELECT
        count(*) AS nb
    FROM road_graph_editing.nodes
    ;
    """
    try:
        data = connection.executeSql(sql_count_nodes)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    stats = []
    for a in data:
        stats.append(a if a else None)

    assert len(stats) == 1
    assert stats[0] is not None
    assert stats[0][0] == 213

    # Insert a new road and edge which crosses the existing edge
    # but with no_intersection_cutting set to True
    sql_insert = """
    INSERT INTO road_graph_editing.roads (road_code, road_type, road_class) VALUES (
        'T003', 'road', 'Départementale'
    ) ON CONFLICT DO NOTHING
    ;
    INSERT INTO road_graph_editing.edges (geom, road_code, no_intersection_cutting) VALUES (
        ST_SetSRID(
            ST_GeomFromText(
                'LineString(
                    473735.18 6896157.09,
                    473492.37 6896195.67,
                    473187.54 6896333.33
                )'
            ),
            2154
        ),
        'T003',
        True
    )
    ;
    """
    try:
        connection.executeSql(sql_insert)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # Test that the number of nodes is only increased by 2
    # which means no node has been created at the intersection with the existing edge
    try:
        data = connection.executeSql(sql_count_nodes)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    stats = []
    for a in data:
        stats.append(a if a else None)

    assert len(stats) == 1
    assert stats[0] is not None
    assert stats[0][0] == 215


def test_no_cutting_of_edges_with_field_no_intersection_cutting_by_nodes(
    rollback_db_connection: psycopg.Connection,
):
    """Test the nodes located on edges having no_intersection_cutting set to True:
    * an existing node under a new edge with no_intersection_cutting does not cut it,
    * a new edge crossing the edge T003 (no_intersection_cutting) does not cut it,
    * a new edge arriving in the middle of the edge T003 cuts it (e.g. a new access road on a highway).
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    sql_count_edges = "SELECT count(*) FROM road_graph_editing.edges WHERE road_code = %s"

    cursor.execute("""
        INSERT INTO road_graph_editing.roads (road_code, road_type, road_class) VALUES
        ('T004', 'road', 'Départementale'),
        ('T005', 'road', 'Départementale'),
        ('T006', 'road', 'Départementale')
    """)

    # A new edge with no_intersection_cutting passing over an existing node
    # which joins at least 3 edges, inside the editing session: it is not cut
    cursor.execute("""
        WITH node AS (
            SELECT n.geom
            FROM road_graph_editing.nodes AS n
            JOIN road_graph_editing.edges AS e
                ON n.id IN (e.start_node, e.end_node)
            WHERE ST_Intersects(
                n.geom,
                (SELECT ST_Buffer(es.geom, -100) FROM road_graph.editing_sessions AS es WHERE es.id = 1)
            )
            GROUP BY n.id, n.geom
            HAVING count(*) >= 3 AND bool_and(NOT e.no_intersection_cutting)
            ORDER BY n.id
            LIMIT 1
        )
        INSERT INTO road_graph_editing.edges (geom, road_code, no_intersection_cutting)
        SELECT ST_MakeLine(ST_Translate(geom, -100, -60), ST_Translate(geom, 100, 60)), 'T004', True
        FROM node
    """)
    cursor.execute(sql_count_edges, ("T004",))
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 1

    # A new edge crossing the edge T003, which has no_intersection_cutting set to True: T003 is not cut
    cursor.execute(sql_count_edges, ("T003",))
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 1
    cursor.execute("""
        INSERT INTO road_graph_editing.edges (geom, road_code)
        SELECT
            ST_MakeLine(
                ST_Translate(ST_LineInterpolatePoint(geom, 0.25), -6, -19),
                ST_Translate(ST_LineInterpolatePoint(geom, 0.25), 6, 19)
            ),
            'T005'
        FROM road_graph_editing.edges
        WHERE road_code = 'T003'
    """)
    cursor.execute(sql_count_edges, ("T003",))
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 1

    # A new edge arriving in the middle of the edge T003: T003 is cut
    cursor.execute("""
        INSERT INTO road_graph_editing.edges (geom, road_code)
        SELECT
            ST_MakeLine(
                ST_Translate(ST_LineInterpolatePoint(geom, 0.6), 18, 57),
                ST_LineInterpolatePoint(geom, 0.6)
            ),
            'T006'
        FROM road_graph_editing.edges
        WHERE road_code = 'T003'
    """)
    cursor.execute(sql_count_edges, ("T003",))
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 2

    # The two parts of T003 and the edge T006 share the same node
    cursor.execute("""
        SELECT count(DISTINCT n.id)
        FROM road_graph_editing.edges AS t006
        JOIN road_graph_editing.nodes AS n
            ON n.id = t006.end_node
        JOIN road_graph_editing.edges AS t003
            ON n.id IN (t003.start_node, t003.end_node)
            AND t003.road_code = 'T003'
        WHERE t006.road_code = 'T006'
    """)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == 1


def test_get_reference_from_point():
    """Test the function road_graph.get_reference_from point which returns references from a point geometry"""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Check the value of the references returned by the function get_reference_from_point
    # This tests only covers a specific case.
    # If the point is between two edges (floating in the air) of the same road,
    # we get the closest edge start, and replace the return references if needed
    #  |---D613---<--(73)------<---(PRV 72+613)| X             |------D613---(PR 62)--------|
    #                                        72+613          62+683
    # the point X should have the references 72+613 if it is close enough to the left edge (< 5m)
    # If not, it should have 62+683 in this example (the references of the previous edge end point)
    sql = """
    WITH get_refs AS (
        SELECT
            road_graph.get_reference_from_point(
                ST_PointFromText('POINT(447899.527 6905276.755)', 2154),
                'D613',
                False
            ) AS under_5m_refs
    )
    SELECT
        under_5m_refs->>'road_code' AS road_code,
        (under_5m_refs->>'marker_code')::integer AS marker_code,
        (under_5m_refs->>'abscissa')::real AS abscissa
    FROM get_refs
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    result = None
    for a in data:
        result = a if a else None

    assert result is not None
    assert result == ["D613", 72, 613.0]


def test_get_reference_from_point_on_markers(rollback_db_connection: psycopg.Connection):
    """The references of a point located on a marker do not depend on the rounding of its coordinates.

    The abscissas of the markers are rounded to the meter. The distance measured from the previous marker
    is different, and was returned when the point was a few micrometers before the marker.
    Only some markers of the road are checked, since each call is slow on this long road.
    """
    sql = """
    SELECT DISTINCT
        m.road_code, m.code, m.abscissa::real,
        r.refs->>'road_code', (r.refs->>'marker_code')::integer, (r.refs->>'abscissa')::real
    FROM road_graph.markers AS m
    CROSS JOIN (VALUES (0, 0), (1e-5, 1e-5), (-1e-5, -1e-5), (1e-5, -1e-5), (-1e-5, 1e-5)) AS d(x, y)
    CROSS JOIN LATERAL road_graph.get_reference_from_point(
        ST_Translate(m.geom, d.x, d.y), m.road_code
    ) AS r(refs)
    WHERE m.road_code = 'D613'
    -- Markers for which the references depended on the rounding of the coordinates
    AND m.code IN (97, 98, 99, 126)
    -- Only the markers located on the road
    AND EXISTS (
        SELECT 1 FROM road_graph.edges AS e
        WHERE e.road_code = m.road_code AND ST_DWithin(e.geom, m.geom, 0.001)
    )
    """
    with rollback_db_connection.cursor() as cursor:
        cursor.execute(sql)
        rows = cursor.fetchall()
        assert len(rows) >= 6
        for row in rows:
            assert row[3:] == row[:3]


def test_get_road_point_from_reference():
    """Test the function get_road_point_from_reference which returns a point geometry"""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)
    # Check the value of the geometry returned by the function get_road_point_from_reference
    sql = """
    WITH get AS (
        SELECT
        road_graph.get_road_point_from_reference(
            'D613', 44, 154.5, 15, 'left'
        )->'geom'->'coordinates' AS coords
    )
    SELECT
        round((g.coords->0)::numeric, 2) AS x,
        round((g.coords->1)::numeric, 2) AS y
    FROM get AS g
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    result = None
    for a in data:
        result = a if a else None

    assert result is not None
    assert result[0] == 473136.24
    assert result[1] == 6895774.58


def test_get_road_point_from_reference_at_edge_ends(rollback_db_connection: psycopg.Connection):
    """The point of a marker located at the end of an edge keeps its offset.

    Such a marker is the start of the next edge, if any. At the end of the road, or before a gap of the road,
    the point is at the end of the edge, even if the abscissa is above the length of the road.
    """
    # Markers located at the end of an edge of their road: 100 markers for each situation,
    # followed by an edge, followed by a gap of the road, or at the end of the road
    sql = """
    WITH marker AS (
        SELECT DISTINCT ON (m.id)
            m.id, m.road_code, m.code, m.abscissa::real AS abscissa, m.geom,
            CASE
                WHEN n.id IS NULL THEN 'end'
                WHEN ST_DWithin(ST_StartPoint(n.geom), ST_EndPoint(e.geom), 0.01) THEN 'edge'
                ELSE 'gap'
            END AS situation
        FROM road_graph.markers AS m
        JOIN road_graph.edges AS e
            ON e.road_code = m.road_code
            AND ST_DWithin(ST_EndPoint(e.geom), m.geom, 0.01)
        LEFT JOIN road_graph.edges AS n
            ON n.id = e.next_edge_id
        WHERE m.abscissa > 0
        ORDER BY m.id, e.id
    ),
    source AS (
        SELECT r.*
        FROM (
            SELECT m.*, row_number() OVER (PARTITION BY m.situation ORDER BY m.id) AS rank
            FROM marker AS m
        ) AS r
        WHERE r.rank <= 100
    ),
    point AS (
        SELECT
            s.*,
            (road_graph.get_road_point_from_reference(
                s.road_code, s.code, s.abscissa, 0, 'left')->>'geom')::geometry AS on_road,
            (road_graph.get_road_point_from_reference(
                s.road_code, s.code, s.abscissa, 5, 'left')->>'geom')::geometry AS on_left,
            (road_graph.get_road_point_from_reference(
                s.road_code, s.code, s.abscissa, 5, 'right')->>'geom')::geometry AS on_right
        FROM source AS s
    )
    SELECT
        situation,
        count(*) AS nb,
        count(*) FILTER (WHERE ST_Distance(on_road, geom) < 0.05) AS nb_on_road,
        count(*) FILTER (WHERE abs(ST_Distance(on_left, on_road) - 5) < 0.05) AS nb_on_left,
        count(*) FILTER (WHERE abs(ST_Distance(on_left, on_right) - 10) < 0.05) AS nb_on_both_sides
    FROM point
    GROUP BY situation
    ORDER BY situation
    """
    with rollback_db_connection.cursor() as cursor:
        cursor.execute(sql)
        assert cursor.fetchall() == [(situation, 100, 100, 100, 100) for situation in ("edge", "end", "gap")]

        # Abscissa above the length of the road: end of the last edge
        cursor.execute(
            """
            SELECT ST_Distance(
                (road_graph.get_road_point_from_reference(
                    e.road_code, e.end_marker, (e.end_abscissa + 5000)::real, 3, 'right')->>'geom')::geometry,
                ST_EndPoint(e.geom)
            )
            FROM road_graph.edges AS e
            WHERE e.next_edge_id IS NULL AND e.road_code = 'D613'
            ORDER BY e.end_cumulative DESC LIMIT 1
            """
        )
        row = cursor.fetchone()
        assert row is not None and abs(row[0] - 3) < 0.05

        # Unknown marker: no point
        cursor.execute("SELECT road_graph.get_road_point_from_reference('D613', 9999, 0, 5, 'left')->>'geom'")
        assert cursor.fetchone() == (None,)


def test_get_road_substring_from_references():
    """Test the function get_road_substring_from_references
    which returns a substring of a road between two references."""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Check the value of the geometry returned by the function get_road_substring_from_references
    # for a big road with many edges and roundabouts on the way
    sql = """
    SELECT
    md5(
        ST_AsText(
            (road_graph.get_road_substring_from_references(
                'D613',
                42,
                120,
                44,
                10,
                3.25,
                'right'
            )->>'geom')::geometry(MULTILINESTRING, 2154)::text,
            2
        )
    )
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    result = None
    for a in data:
        result = a if a else None

    assert result is not None
    assert result[0] == "24b45d0af6187de25a9e26c9788c6262"

    # Same test for a roundabout
    sql = """
    SELECT
        ST_AsText(
            (road_graph_editing.get_road_substring_from_references(
                'R001',
                0,
                10,
                0,
                30,
                2,
                'right'
            )->>'geom')::geometry(MULTILINESTRING, 2154)::text,
            -- maximum digits after the decimal point for coordinates
            1
        )
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    result = None
    for a in data:
        result = a if a else None

    assert result is not None
    assert result[0] == (
        "MULTILINESTRING(("
        "474012.5 6895004.4,474012.4 6895004.2,474012.3 6895004.1,474012.3 6895004,474012.2 6895003.8,"
        "474012.2 6895003.7,474012.1 6895003.7,474012.1 6895003.5,474012.1 6895003.4,474012 6895003.3,"
        "474012 6895003.2,474011.9 6895003.1,474011.9 6895003,474011.8 6895002.8,474011.8 6895002.7,"
        "474011.8 6895002.6,474011.8 6895002.6,474011.7 6895002.4,474011.7 6895002.3,474011.7 6895002.2,"
        "474011.6 6895002.1,474011.6 6895002,474011.6 6895001.8,474011.5 6895001.7,474011.5 6895001.5,"
        "474011.5 6895001.5,474011.5 6895001.3,474011.5 6895001.2,474011.4 6895001.1,474011.4 6895000.9,"
        "474011.4 6895000.9,474011.4 6895000.8,474011.4 6895000.6,474011.4 6895000.5,474011.4 6895000.3,"
        "474011.3 6895000.2,474011.3 6895000,474011.3 6894999.9,474011.3 6894999.8,474011.3 6894999.7,"
        "474011.3 6894999.6,474011.3 6894999.4,474011.3 6894999.3,474011.3 6894999.2,474011.3 6894999.1,"
        "474011.3 6894999,474011.3 6894998.8,474011.4 6894998.7,474011.4 6894998.5,474011.4 6894998.4,"
        "474011.4 6894998.2,474011.4 6894998.1,474011.4 6894998.1,474011.4 6894997.9,474011.5 6894997.8,"
        "474011.5 6894997.7,474011.5 6894997.5,474011.5 6894997.5,474011.5 6894997.3,474011.6 6894997.2,"
        "474011.6 6894997,474011.6 6894996.9,474011.7 6894996.8,474011.7 6894996.7,474011.7 6894996.6,"
        "474011.8 6894996.4,474011.8 6894996.4,474011.8 6894996.3,474011.8 6894996.2,474011.9 6894996,"
        "474011.9 6894995.9,474012 6894995.8,474012 6894995.7,474012.1 6894995.6,474012.1 6894995.5,"
        "474012.1 6894995.3,474012.2 6894995.3,474012.2 6894995.2,474012.3 6894995,474012.3 6894994.9,"
        "474012.4 6894994.8,474012.5 6894994.6,474012.6 6894994.4,474012.7 6894994.2,474012.8 6894994,"
        "474012.8 6894994,474012.9 6894993.8,474012.9 6894993.8,474013 6894993.6,474013.1 6894993.6,"
        "474013.2 6894993.4,474013.2 6894993.4,474013.3 6894993.3,474013.4 6894993,474013.5 6894993,"
        "474013.5 6894992.9,474013.6 6894992.9,474013.6 6894992.7,474013.7 6894992.7,474013.8 6894992.5,"
        "474013.9 6894992.4,474014 6894992.3,474014.1 6894992.2,474014.2 6894992.1,474014.3 6894992,"
        "474014.4 6894991.9,474014.4 6894991.9,474014.5 6894991.8,474014.6 6894991.6,474014.7 6894991.5,"
        "474014.8 6894991.5,474014.9 6894991.4,474015 6894991.3,474015.2 6894991.2,474015.3 6894991.1,"
        "474015.4 6894991,474015.5 6894990.9,474015.6 6894990.8,474015.6 6894990.8,474015.8 6894990.7,"
        "474016 6894990.5,474016.1 6894990.4,474016.2 6894990.3,474016.4 6894990.3,474016.5 6894990.2,"
        "474016.5 6894990.2,474016.8 6894990,474016.9 6894989.9,474017 6894989.9,474017.1 6894989.8,"
        "474017.2 6894989.8,474017.4 6894989.7,474017.5 6894989.6,474017.6 6894989.6,474017.7 6894989.5,"
        "474017.8 6894989.5,474017.9 6894989.4,474018 6894989.4,474018.2 6894989.3,474018.2 6894989.3,"
        "474018.4 6894989.2,474018.5 6894989.2,474018.6 6894989.2,474018.7 6894989.1,474018.8 6894989.1,"
        "474018.9 6894989.1,474019.1 6894989,474019.2 6894989,474019.3 6894988.9,474019.5 6894988.9,"
        "474019.6 6894988.9,474019.8 6894988.8,474019.9 6894988.8,474020 6894988.8,474020.1 6894988.8,"
        "474020.2 6894988.7,474020.5 6894988.7,474020.6 6894988.6,474020.8 6894988.6,474021 6894988.6,"
        "474021 6894988.6,474021.1 6894988.6,474021.2 6894988.6,474021.3 6894988.6,474021.6 6894988.5,"
        "474022 6894988.5,474022.1 6894988.5,474022.1 6894988.5,474022.5 6894988.5,474022.6 6894988.5,"
        "474022.7 6894988.5,474022.8 6894988.5,474022.9 6894988.5,474023.2 6894988.6,474023.3 6894988.6,"
        "474023.4 6894988.6,474023.5 6894988.6,474023.6 6894988.6,474023.6 6894988.6,474023.8 6894988.6,"
        "474024 6894988.6,474024.1 6894988.7,474024.2 6894988.7,474024.4 6894988.7))"
    )

    # For roundabout, we must check that the corrections are applied for abscissa close to the marker 0
    sql = """
    SELECT
    -- check start point
    road_graph_editing.get_road_substring_from_references('R001', 0,  0.0, 0,  30.00, 0, 'right')->>'geom',
    road_graph_editing.get_road_substring_from_references('R001', 0,  0.9, 0,  30.00, 0, 'right')->>'geom',
    road_graph_editing.get_road_substring_from_references('R001', 0,  0.0, 0,  30.00, 0, 'right')->>'geom',
    road_graph_editing.get_road_substring_from_references('R001', 0, 56.0, 0,  30.00, 0, 'right')->>'geom',
    -- check end point
    road_graph_editing.get_road_substring_from_references('R001', 0,  5.0, 0,    0.5, 0, 'right')->>'geom',
    road_graph_editing.get_road_substring_from_references('R001', 0,  5.0, 0,  56.46, 0, 'right')->>'geom',
    road_graph_editing.get_road_substring_from_references('R001', 0,  0.0, 0,  56.00, 0, 'right')->>'geom',
    road_graph_editing.get_road_substring_from_references('R001', 0,  0.9, 0,  56.46, 0, 'right')->>'geom'
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    result = None
    for a in data:
        result = a if a else None

    assert result is not None
    assert result[0] == result[1]
    assert result[2] == result[3]
    assert result[4] == result[5]
    assert result[6] == result[7]

    # Check the value of the geometry returned by the function get_road_substring_from_references
    # when using the optionnal parameters _from_first_edge_start & _to_last_edge_end
    sql = """
    SELECT
        ST_AsText(
            (road_graph.get_road_substring_from_references(
                'D138',
                8,
                210,
                8,
                230,
                0.0,
                'left',
                True,
                False
            )->>'geom')::geometry(MULTILINESTRING, 2154)::text,
            1
        ),
        ST_AsText(
            (road_graph.get_road_substring_from_references(
                'D138',
                8,
                210,
                8,
                230,
                0.0,
                'left',
                False,
                True
            )->>'geom')::geometry(MULTILINESTRING, 2154)::text,
            1
        ),
        ST_AsText(
            (road_graph.get_road_substring_from_references(
                'D138',
                8,
                210,
                8,
                230,
                0.0,
                'left',
                True,
                True
            )->>'geom')::geometry(MULTILINESTRING, 2154)::text,
            1
        )
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    result = None
    for a in data:
        result = a if a else None

    assert result is not None
    assert result == [
        "MULTILINESTRING((473558.8 6895759.5,473558.1 6895755.1,473556.8 "
        "6895751.2,473554.9 6895747.1,473552.5 6895741.7,473550.5 "
        "6895736.5,473547.2 6895728.8,473540.3 6895713.2,473534.5 "
        "6895699.6,473528.8 6895685.5,473527.3 6895681.7,473521.9 "
        "6895668.2,473519.8 6895656.2,473520.8 6895645.2,473523.7 "
        "6895635.2,473529.6 6895623.1,473534.6 6895616.1,473542.5 "
        "6895606.1,473549.4 6895598,473556.4 6895595,473572.4 6895591.8,473585.4 "
        "6895589.7,473607.4 6895591.6,473643.4 6895592.3,473668.4 "
        "6895593.2,473680.4 6895591.1,473684 6895589.4))",
        "MULTILINESTRING((473664.6 6895593.1,473668.4 6895593.2,473680.4 6895591.1,473695.4 6895584))",
        "MULTILINESTRING((473558.8 6895759.5,473558.1 6895755.1,473556.8 "
        "6895751.2,473554.9 6895747.1,473552.5 6895741.7,473550.5 "
        "6895736.5,473547.2 6895728.8,473540.3 6895713.2,473534.5 "
        "6895699.6,473528.8 6895685.5,473527.3 6895681.7,473521.9 "
        "6895668.2,473519.8 6895656.2,473520.8 6895645.2,473523.7 "
        "6895635.2,473529.6 6895623.1,473534.6 6895616.1,473542.5 "
        "6895606.1,473549.4 6895598,473556.4 6895595,473572.4 6895591.8,473585.4 "
        "6895589.7,473607.4 6895591.6,473643.4 6895592.3,473668.4 "
        "6895593.2,473680.4 6895591.1,473695.4 6895584))",
    ]


# Imprecise GPS track in EPSG:4326 (+/- 7m) going through the road D40,
# the roundabout GIR_D40_D16-1 and the road D16
GPS_TRACK_WKT = (
    "LINESTRING(-0.044052 49.020203,-0.043663 49.019952,-0.043503 49.019834,-0.043232 49.019758,"
    "-0.042817 49.01972,-0.04232 49.019707,-0.041969 49.019717,-0.041419 49.01973,-0.040947 49.019721,"
    "-0.040215 49.019705,-0.039546 49.019687,-0.039268 49.019656,-0.039167 49.019629,-0.038928 49.019567,"
    "-0.038934 49.019524,-0.038806 49.019484,-0.038675 49.019444,-0.038629 49.019401,-0.038761 49.019223,"
    "-0.038928 49.018876,-0.038944 49.018562,-0.038938 49.018271,-0.039021 49.018016,-0.03919 49.017737,"
    "-0.039312 49.017429,-0.039288 49.017182,-0.039202 49.017039,-0.039198 49.016874,-0.039302 49.016683,"
    "-0.039396 49.016463,-0.039369 49.016225,-0.039223 49.015851,-0.039072 49.015271,-0.039042 49.014722,"
    "-0.039105 49.014463,-0.039099 49.014186,-0.039025 49.01388,-0.038989 49.013559,-0.0391 49.013213,"
    "-0.039313 49.012978)"
)


def test_get_snapped_line_from_track():
    """Test the function get_snapped_line_from_track
    which snaps an imprecise GPS track on the road graph edges."""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # The snapped line must be made of only one part
    # and all its vertices must be on the edges of the 3 roads
    sql = f"""
    WITH snapped AS (
        SELECT road_graph.get_snapped_line_from_track(
            ST_GeomFromText('{GPS_TRACK_WKT}', 4326)
        ) AS geom
    ),
    vertices AS (
        SELECT d.geom
        FROM snapped AS s, ST_DumpPoints(s.geom) AS d
    )
    SELECT
        ST_SRID(s.geom),
        ST_NumGeometries(s.geom),
        round(ST_Length(s.geom)::numeric, 2),
        (
            SELECT count(*)
            FROM vertices AS v
            WHERE NOT EXISTS (
                SELECT 1
                FROM road_graph.edges AS e
                WHERE e.road_code IN ('D40', 'GIR_D40_D16-1', 'D16')
                AND ST_DWithin(e.geom, v.geom, 0.01)
            )
        ) AS vertices_outside_edges
    FROM snapped AS s
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    result = None
    for a in data:
        result = a if a else None

    assert result is not None
    assert result == [2154, 1, 1153.96, 0]


def test_get_road_sections_from_snapped_line():
    """Test the function get_road_sections_from_snapped_line
    which returns the references of the roads followed by a line."""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # The zigzags of the GPS track between the roads must have been removed
    # and the roundabout start must have the abscissa 0 (and not its length)
    sql = f"""
    SELECT
        r.road_order, r.road_code,
        r.start_marker, round(r.start_abscissa::numeric, 2),
        r.end_marker, round(r.end_abscissa::numeric, 2),
        r.direction, round(r.length::numeric, 2)
    FROM road_graph.get_road_sections_from_snapped_line(
        road_graph.get_snapped_line_from_track(
            ST_GeomFromText('{GPS_TRACK_WKT}', 4326)
        )
    ) AS r
    ORDER BY r.road_order
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    assert data == [
        [1, "D40", 14, 905.27, 15, 396.15, "downstream", 399.6],
        [2, "GIR_D40_D16-1", 0, 0.0, 0, 39.17, "downstream", 39.17],
        [3, "D16", 0, 716.82, 0, 1.62, "upstream", 715.19],
    ]


def test_get_road_sections_from_line_algorithm(processing_provider: Provider):
    """Test the Processing algorithm Get road sections from a line (GPS track),
    with the GPS track in EPSG:4326 used by the tests of the database functions."""
    layer = QgsVectorLayer("LineString?crs=EPSG:4326&field=name:string", "tracks", "memory")
    assert layer.isValid()
    feature = QgsFeature(layer.fields())
    feature.setAttributes(["track 1"])
    feature.setGeometry(QgsGeometry.fromWkt(GPS_TRACK_WKT))
    provider = layer.dataProvider()
    assert provider is not None
    assert provider.addFeatures([feature])[0]

    output = processing.run(
        f"{processing_provider.id()}:get_road_sections_from_line",
        {
            "CONNECTION_NAME": "test",
            "INPUT": layer,
            "SNAP_LINE": True,
            "OUTPUT": "TEMPORARY_OUTPUT",
        },
        feedback=LoggerProcessingFeedBack(),
    )
    assert output is not None
    output_layer = output["OUTPUT"]

    # The road sections are created in the coordinate reference system of the road graph
    assert output_layer.crs().authid() == "EPSG:2154"
    assert output_layer.fields().names() == [
        "name",
        "road_order",
        "road_code",
        "start_marker",
        "start_abscissa",
        "start_cumulative",
        "end_marker",
        "end_abscissa",
        "end_cumulative",
        "direction",
        "length",
    ]

    # Same sections as the database function road_graph.get_road_sections_from_snapped_line
    # The real values are rounded to 2 decimals
    sections = [
        [
            f["name"],
            f["road_order"],
            f["road_code"],
            f["start_marker"],
            f["start_abscissa"],
            f["end_marker"],
            f["end_abscissa"],
            f["direction"],
            f["length"],
        ]
        for f in output_layer.getFeatures()
    ]
    assert sections == [
        ["track 1", 1, "D40", 14, 905.27, 15, 396.15, "downstream", 399.6],
        ["track 1", 2, "GIR_D40_D16-1", 0, 0.0, 0, 39.17, "downstream", 39.17],
        ["track 1", 3, "D16", 0, 716.82, 0, 1.62, "upstream", 715.19],
    ]

    for f in output_layer.getFeatures():
        for field in ("start_abscissa", "start_cumulative", "end_abscissa", "end_cumulative", "length"):
            assert f[field] == round(f[field], 2)
        # The geometries are the parts of the snapped line on each road
        assert abs(f.geometry().length() - f["length"]) < 0.01

    # Without snapping: the line made of the sections already follows the road graph edges,
    # and gives the same sections
    snapped_layer = QgsVectorLayer("MultiLineString?crs=EPSG:2154&field=name:string", "snapped", "memory")
    snapped_feature = QgsFeature(snapped_layer.fields())
    snapped_feature.setAttributes(["snapped track"])
    snapped_feature.setGeometry(
        QgsGeometry.collectGeometry([f.geometry() for f in output_layer.getFeatures()])
    )
    provider = snapped_layer.dataProvider()
    assert provider is not None
    assert provider.addFeatures([snapped_feature])[0]
    output = processing.run(
        f"{processing_provider.id()}:get_road_sections_from_line",
        {
            "CONNECTION_NAME": "test",
            "INPUT": snapped_layer,
            "SNAP_LINE": False,
            "OUTPUT": "TEMPORARY_OUTPUT",
        },
        feedback=LoggerProcessingFeedBack(),
    )
    assert output is not None
    assert [
        [f["name"], f["road_order"], f["road_code"], f["direction"]] for f in output["OUTPUT"].getFeatures()
    ] == [
        ["snapped track", 1, "D40", "downstream"],
        ["snapped track", 2, "GIR_D40_D16-1", "downstream"],
        ["snapped track", 3, "D16", "upstream"],
    ]


def test_get_updated_roads_from_editing_session():
    """Test the function get_updated_roads_from_editing_session
    which returns an array of a distinct road codes for the edited objects."""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Check the value of the geometry returned by the function get_road_substring_from_references
    # for a big road with many edges and roundabouts on the way
    sql = """
        SELECT
            array_to_string(road_codes, ',') AS road_codes
        FROM road_graph.get_updated_roads_from_editing_session(1)
    ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    result = None
    for a in data:
        result = a if a else None

    assert result is not None
    assert result[0] == "D138,D152,R001,T001,T003,TC002"


def test_editing_session_logged_objects():
    """Test the function get_editing_session_logged_objects
    which returns a table of the edited objects for a given editing session."""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Get all the ids that have been inserted, updated or deleted
    sql = """
        SELECT
            status,
            logged_ids->'nodes' AS nodes,
            logged_ids->'roads' AS roads,
            logged_ids->'edges' AS edges,
            logged_ids->'markers' AS markers
        FROM road_graph.editing_sessions
        WHERE id = 1
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    results = []
    for a in data:
        results.append(a if a else None)

    assert len(results) == 1
    assert results[0] is not None
    assert results[0][0] == "edited"
    assert json.loads(results[0][1]) == {
        "1518": "D",
        "5720": "I",
        "5721": "I",
        "5722": "I",
        "5723": "I",
        "5724": "I",
        "5725": "I",
        "5726": "I",
        "5728": "I",
        "5729": "I",
        "5730": "I",
    }
    assert json.loads(results[0][2]) == {
        "2276": "I",
        "2277": "I",
        "2278": "I",
        "2279": "I",
    }
    assert json.loads(results[0][3]) == {
        "861": "D",
        "862": "U",
        "903": "U",
        "926": "U",
        "934": "U",
        "3492": "U",
        "3529": "D",
        "3530": "D",
        "3532": "U",
        "3536": "U",
        "3539": "U",
        "7810": "I",
        "7811": "I",
        "7813": "I",
        "7814": "I",
        "7815": "I",
        "7816": "I",
        "7817": "I",
        "7818": "I",
        "7821": "I",
        "7823": "I",
    }
    assert json.loads(results[0][4]) == {
        "15372": "I",
        "15373": "I",
        "15374": "I",
        "15375": "I",
        "15376": "I",
        "1703": "D",
        "1708": "D",
        "1735": "D",
        "1748": "D",
        "1749": "D",
        "6364": "D",
        "6373": "D",
        "6374": "D",
    }


def create_managed_objects(connection):
    """Create demo data for managed objects tests"""

    # Data for demo_trees & demo_safety_barriers tables
    sql = """
    CREATE SCHEMA IF NOT EXISTS managed;

    DROP TABLE IF EXISTS managed.demo_trees;
    CREATE TABLE managed.demo_trees (
        id integer PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY,
        species text NOT NULL,
        road_code text,
        marker_code integer,
        abscissa real,
        side text,
        "offset" real,
        cumulative real,
        geom geometry(POINT, 2154)
    );
    INSERT INTO managed.demo_trees (
        geom, species, road_code
    )
    VALUES
    (ST_GeomFromText('POINT (474049.68310790724353865 6895534.87613039277493954)', 2154), 'oak', 'D152'),
    (ST_GeomFromText('POINT (474991.98703928786562756 6897074.61729546636343002)', 2154), 'Pine', 'D152'),
    (ST_GeomFromText('POINT (473446.07317439571488649 6895338.24274811241775751)', 2154), 'Oak', 'D138B'),
    (ST_GeomFromText('POINT (473829.80845442262943834 6895345.88880515471100807)', 2154), 'Palm', 'D138'),
    (ST_GeomFromText('POINT (473803.34569239366101101 6895735.09917744528502226)', 2154), 'Palm', 'D613'),
    (ST_GeomFromText('POINT (473537.64260058221407235 6895619.81025402713567019)', 2154), 'Oak', 'D138'),
    (ST_GeomFromText('POINT (474017.87587088462896645 6895007.75976957567036152)', 2154), 'Pine', 'D138')
    ;

    DROP TABLE IF EXISTS managed.demo_safety_barriers;
    CREATE TABLE managed.demo_safety_barriers (
        id integer PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY,
        material text NOT NULL,
        road_code text,
        start_marker_code integer,
        start_abscissa real,
        end_marker_code integer,
        end_abscissa real,
        "offset" real,
        side text,
        geom geometry(MULTILINESTRING, 2154)
    );
    INSERT INTO managed.demo_safety_barriers (
        material, road_code,
        start_marker_code, start_abscissa,
        end_marker_code, end_abscissa,
        "offset", side
    )
    VALUES
    (
        'Metal', 'D613',
        43, 120.0,
        45, 18.0 ,
        2.0, 'right'
    ),
    (
        'Metal', 'D152',
        9, 5.0 ,
        9, 58.0,
        1.0, 'left'
    ),
    (
        'Metal', 'D72',
        2, 100.0,
        3, 10.0 ,
        0, 'right'
    ),
    (
        'Metal', 'D138B',
        9, 10.0,
        9, 500.0,
        0, 'right'
    )
    ;

    TRUNCATE road_graph.managed_objects RESTART IDENTITY;
    INSERT INTO road_graph.managed_objects (
        schema_name, table_name,
        geometry_type, update_policy_on_graph_change
    )
    VALUES
    ('managed', 'demo_trees', 'POINT', 'references'),
    ('managed', 'demo_safety_barriers', 'MULTILINESTRING', 'geometry')
    ;
    """
    try:
        connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))


def test_update_managed_objects():
    """Tests the functions allowing to update objects from another tables
    based on the road_graph schema data
    """

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Create test data
    create_managed_objects(connection)

    # Calculate references from trees geometries
    sql = """
        SELECT road_graph.update_table_references_from_geometries(
            'managed', 'demo_trees', NULL
        );
        -- Get the updated data
        SELECT
            id, species,
            road_code, marker_code, abscissa,
            side, "offset", cumulative
        FROM managed.demo_trees
        ORDER BY id;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    trees = []
    for a in data:
        trees.append(a if a else None)

    # Check the number of trees
    assert len(trees) == 7
    assert trees is not None

    # Check the values of the references for each tree
    assert trees[0] is not None
    assert trees[1] is not None
    assert trees[2] is not None
    assert trees[3] is not None
    assert trees[4] is not None
    assert trees[5] is not None
    assert trees[6] is not None
    assert trees[0:7] == [
        [1, "oak", "D152", 9, 483.16, "left", 8.19, 9607.04],
        [2, "Pine", "D152", 11, 254.87, "right", 9.36, 11381.35],
        [3, "Oak", "D138B", 8, 612.09, "right", 11.4, 369.09],
        [4, "Palm", "D138", 8, 587.48, "right", 16.32, 8602.14],
        [5, "Palm", "D613", 43, 450.53, "left", 6.83, 42395.26],
        [6, "Oak", "D138", 8, 69.01, "left", 4.63, 8084.04],
        [7, "Pine", "D138", 8, 971.62, "left", 0.9, 8986.28],
    ]

    # Change the reference of a tree and check if the geometry is correctly updated
    sql = """
        UPDATE managed.demo_trees
        SET abscissa = abscissa + 10
        WHERE id = 1
        ;
        SELECT road_graph.update_table_geometries_from_references(
            'managed', 'demo_trees', array['D152']::text[]
        );
        -- Get the updated data
        SELECT
            id, ST_AsText(geom, 2) AS wkt
        FROM managed.demo_trees
        WHERE id = 1
        ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    tree = None
    for a in data:
        tree = a if a else None
    assert tree is not None
    assert tree == [1, "POINT(474053.47 6895544.44)"]

    # Table demo_safety_barriers: create geometries from references and check the values
    sql = """
        SELECT road_graph.update_table_geometries_from_references(
            'managed', 'demo_safety_barriers', NULL::text[]
        );
        -- Get the updated data
        SELECT
            id, ST_AsText(ST_ReducePrecision(ST_Multi(geom), 0.1), 2) AS wkt
        FROM managed.demo_safety_barriers
        ORDER BY id
        ;
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    barriers = []
    for a in data:
        barriers.append(a if a else None)
    # Check the number of barriers
    assert len(barriers) == 4
    assert barriers[0] is not None
    # assert barriers[1] is not None
    # assert barriers[2] is not None
    # assert barriers[3] is not None
    # do not test 1 as it is a very long multilinestring
    assert barriers[1:] == [
        [
            2,
            "MULTILINESTRING((474023.6 6895055.9,474025.8 6895107.7,474025.8 6895107.8,474025.9 6895108.9))",
        ],
        [
            3,
            "MULTILINESTRING((477047.8 6893031.1,477131.7 6893082.7,477186 6893116.3,"
            "477207.1 6893132.1,477217.2 6893143.1,477230.3 6893161,477238.4 6893183.9,"
            "477266.1 6893270.8,477288.7 6893358.6,477297.9 6893393.6,477316.3 6893442.4,"
            "477341.8 6893519.3,477354.1 6893567.2,477369.4 6893610.1,477389.8 6893662,"
            "477406.1 6893700.9,477427.4 6893746.7,477440.6 6893779.6,477448.2 6893812.7))",
        ],
        [
            4,
            "MULTILINESTRING((473276.7 6895000.2,473274.2 6894994.8,473252.9 "
            "6894954.9,473249.9 6894950.9,473234.7 6894923,473204.4 6894876.2,473170 "
            "6894821.5,473149.7 6894786.6,473133.5 6894748.7,473116.2 "
            "6894712.8,473103.1 6894690.9,473055.6 6894624.2,473026.9 6894579.8))",
        ],
    ]


def test_add_managed_object_reference_fields(rollback_db_connection: psycopg.Connection):
    """Add the reference fields to managed object tables, depending on their geometry type.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()
    sql = "SELECT * FROM road_graph.add_managed_object_reference_fields(%s, %s, %s)"

    # Point table without any reference field
    cursor.execute("""
        CREATE TABLE managed.test_signs (
            id integer PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY,
            label text,
            geom geometry(Point, 2154)
        )
    """)
    cursor.execute(sql, ("managed", "test_signs", True))
    assert cursor.fetchall() == [
        ("road_code", "text", "added"),
        ("marker_code", "integer", "added"),
        ("abscissa", "real", "added"),
        ("cumulative", "real", "added"),
        ("offset", "real", "added"),
        ("side", "text", "added"),
    ]
    # The fields are not added twice
    cursor.execute(sql, ("managed", "test_signs", True))
    assert {row[2] for row in cursor.fetchall()} == {"already exists"}

    # Line table with existing fields, one of them with another type, without the optional fields
    cursor.execute("""
        CREATE TABLE managed.test_hedges (
            id integer PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY,
            road_code text,
            start_abscissa numeric,
            geom geometry(MultiLineString, 2154)
        )
    """)
    cursor.execute(sql, ("managed", "test_hedges", False))
    assert cursor.fetchall() == [
        ("road_code", "text", "already exists"),
        ("start_marker_code", "integer", "added"),
        ("start_abscissa", "real", "already exists with the type numeric"),
        ("end_marker_code", "integer", "added"),
        ("end_abscissa", "real", "added"),
    ]

    # Errors
    cursor.execute(sql, ("managed", "unknown_table", True))
    assert cursor.fetchall() == [(None, None, "table not found")]
    cursor.execute(
        "CREATE TABLE managed.test_polygons (id integer PRIMARY KEY, geom geometry(Polygon, 2154))"
    )
    cursor.execute(sql, ("managed", "test_polygons", True))
    assert cursor.fetchall() == [(None, None, "geometry type not supported: polygon")]
    cursor.execute("CREATE TABLE managed.test_no_geom (id integer PRIMARY KEY)")
    cursor.execute(sql, ("managed", "test_no_geom", True))
    assert cursor.fetchall() == [(None, None, "geom column not found")]

    # All the tables listed in road_graph.managed_objects, as written in the documentation
    cursor.execute("""
        SELECT o.schema_name, o.table_name, f.field_name, f.field_status
        FROM road_graph.managed_objects AS o
        CROSS JOIN LATERAL road_graph.add_managed_object_reference_fields(o.schema_name, o.table_name) AS f
        ORDER BY o.id
    """)
    rows = cursor.fetchall()
    assert ("managed", "demo_trees", "marker_code", "already exists") in rows
    assert ("managed", "demo_safety_barriers", "start_cumulative", "added") in rows


def test_split_table_linestring_feature_by_point(rollback_db_connection: psycopg.Connection):
    """Split a managed object linestring by a point, like the Lizmap action split_line_by_point.
    The safety barrier 3 (D72, 2+100 -> 3+10) has no trigger calculating the references:
    the function must set the references of the cut point.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Cut point at 40% of the line, and its references
    cursor.execute("""
        SELECT
            ST_AsText(ST_LineInterpolatePoint(ST_GeometryN(geom, 1), 0.4)),
            road_graph.get_reference_from_point(
                ST_LineInterpolatePoint(ST_GeometryN(geom, 1), 0.4), road_code
            )
        FROM managed.demo_safety_barriers
        WHERE id = 3
    """)
    row = cursor.fetchone()
    assert row is not None
    point, point_references = row
    cut_marker = point_references["marker_code"]
    cut_abscissa = round(float(point_references["abscissa"]), 2)

    cursor.execute(
        """
        SELECT road_graph.split_table_linestring_feature_by_point(
            'managed', 'demo_safety_barriers', 3, ST_GeomFromText(%s, 2154)
        )->>'status'
        """,
        (point,),
    )
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "success"

    # The feature keeps its start references, and ends at the cut point.
    # The new feature starts at the cut point, and keeps the end references
    cursor.execute("""
        SELECT
            start_marker_code, round(start_abscissa::numeric, 2)::float,
            end_marker_code, round(end_abscissa::numeric, 2)::float,
            "offset", side
        FROM managed.demo_safety_barriers
        WHERE road_code = 'D72'
        ORDER BY id
    """)
    rows = cursor.fetchall()
    assert len(rows) == 2
    assert list(rows[0]) == [2, 100.0, cut_marker, cut_abscissa, 0.0, "right"]
    assert list(rows[1]) == [cut_marker, cut_abscissa, 3, 10.0, 0.0, "right"]

    # Same split for a feature digitized in the opposite direction of the road,
    # whose references are stored in the road direction (2+100 -> 3+10).
    # Before, each part got the references of the other part.
    # The table also has the cumulative fields, which must be set
    rollback_db_connection.rollback()
    cursor.execute("""
        ALTER TABLE managed.demo_safety_barriers
        ADD COLUMN start_cumulative real, ADD COLUMN end_cumulative real
    """)
    cursor.execute("""
        UPDATE managed.demo_safety_barriers
        SET geom = ST_Reverse(geom)
        WHERE id = 3
        RETURNING
            ST_AsText(ST_EndPoint(ST_GeometryN(geom, ST_NumGeometries(geom)))),
            ST_AsText(ST_StartPoint(ST_GeometryN(geom, 1)))
    """)
    row = cursor.fetchone()
    assert row is not None
    # Start and end points in the road direction
    road_start_point, road_end_point = row
    cursor.execute(
        """
        SELECT road_graph.split_table_linestring_feature_by_point(
            'managed', 'demo_safety_barriers', 3, ST_GeomFromText(%s, 2154)
        )->>'status'
        """,
        (point,),
    )
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "success"

    # The two features follow the road direction, like the geometries calculated from the references:
    # the feature goes from 2+100 to the cut point, and the new feature from the cut point to 3+10
    cursor.execute("""
        SELECT
            start_marker_code, round(start_abscissa::numeric, 2)::float,
            end_marker_code, round(end_abscissa::numeric, 2)::float,
            ST_AsText(ST_StartPoint(ST_GeometryN(geom, 1))),
            ST_AsText(ST_EndPoint(ST_GeometryN(geom, ST_NumGeometries(geom)))),
            round(start_cumulative::numeric, 2)::float,
            round(end_cumulative::numeric, 2)::float
        FROM managed.demo_safety_barriers
        WHERE road_code = 'D72'
        ORDER BY id
    """)
    rows = cursor.fetchall()
    assert len(rows) == 2
    assert list(rows[0][0:4]) == [2, 100.0, cut_marker, cut_abscissa]
    assert list(rows[1][0:4]) == [cut_marker, cut_abscissa, 3, 10.0]
    assert rows[0][4] == road_start_point
    assert rows[1][5] == road_end_point
    # The first feature ends where the second feature starts
    assert rows[0][5] == rows[1][4]
    # Cumulative distances: the cut point ends the first feature and starts the second one
    cut_cumulative = round(float(point_references["cumulative"]), 2)
    assert rows[0][7] == cut_cumulative
    assert rows[1][6] == cut_cumulative
    assert rows[0][6] < cut_cumulative < rows[1][7]

    # The references stored in the opposite order (3+10 -> 2+100) give the same result
    rollback_db_connection.rollback()
    cursor.execute("""
        UPDATE managed.demo_safety_barriers
        SET
            geom = ST_Reverse(geom),
            start_marker_code = 3, start_abscissa = 10,
            end_marker_code = 2, end_abscissa = 100
        WHERE id = 3
    """)
    cursor.execute(
        """
        SELECT road_graph.split_table_linestring_feature_by_point(
            'managed', 'demo_safety_barriers', 3, ST_GeomFromText(%s, 2154)
        )->>'status'
        """,
        (point,),
    )
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "success"
    cursor.execute("""
        SELECT
            start_marker_code, round(start_abscissa::numeric, 2)::float,
            end_marker_code, round(end_abscissa::numeric, 2)::float
        FROM managed.demo_safety_barriers
        WHERE road_code = 'D72'
        ORDER BY id
    """)
    rows = cursor.fetchall()
    assert [list(r) for r in rows] == [
        [2, 100.0, cut_marker, cut_abscissa],
        [cut_marker, cut_abscissa, 3, 10.0],
    ]


def test_merge_table_linestring_features(rollback_db_connection: psycopg.Connection):
    """Merge two managed object lines, like the Lizmap action merge_selected_lines.
    The safety barrier 3 (D72, 2+100 -> 3+10) is first split in two features.
    The feature A, chosen first, is the second part (downstream): it must be kept with its field values,
    and get the references of the merged line, in the road direction.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Split the safety barrier 3 at 40% of the line
    cursor.execute("""
        SELECT road_graph.split_table_linestring_feature_by_point(
            'managed', 'demo_safety_barriers', 3,
            (
                SELECT ST_LineInterpolatePoint(ST_GeometryN(geom, 1), 0.4)
                FROM managed.demo_safety_barriers WHERE id = 3
            )
        )->>'status'
    """)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "success"

    # The new feature (second part) gets another material, to check the kept values
    cursor.execute("""
        UPDATE managed.demo_safety_barriers
        SET material = 'Wood'
        WHERE road_code = 'D72' AND id != 3
        RETURNING id
    """)
    row = cursor.fetchone()
    assert row is not None
    feature_id_a = row[0]

    # Merge: the feature A is the second part, the feature B is the first part
    cursor.execute(
        """
        SELECT road_graph.merge_table_linestring_features(
            'managed', 'demo_safety_barriers', %s, 3
        )->>'status'
        """,
        (feature_id_a,),
    )
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "success"

    # Only the feature A remains, with its values and the references of the merged line
    cursor.execute("""
        SELECT
            id, material,
            start_marker_code, round(start_abscissa::numeric, 0)::float,
            end_marker_code, round(end_abscissa::numeric, 0)::float
        FROM managed.demo_safety_barriers
        WHERE road_code = 'D72'
        ORDER BY id
    """)
    rows = cursor.fetchall()
    assert [list(r) for r in rows] == [[feature_id_a, "Wood", 2, 100.0, 3, 10.0]]


def test_trigger_managed_line_references_follow_road_direction(rollback_db_connection: psycopg.Connection):
    """The trigger trg_calculate_managed_object_references calculates the references of a line
    in the road direction (start before end), even if the line is digitized in the opposite direction,
    like the function update_table_references_from_geometries.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()
    cursor.execute("""
        CREATE TRIGGER trg_calculate_managed_object_references
        BEFORE INSERT OR UPDATE OF geom ON managed.demo_safety_barriers
        FOR EACH ROW EXECUTE PROCEDURE road_graph.calculate_managed_object_references()
    """)
    # Line of the road D72 from 2+200 to 2+600, digitized in the opposite direction
    cursor.execute("""
        INSERT INTO managed.demo_safety_barriers (material, road_code, geom)
        SELECT
            'Metal', 'D72',
            ST_Multi(ST_Reverse(ST_GeometryN((
                road_graph.get_road_substring_from_references('D72', 2, 200, 2, 600, 0, 'right')->>'geom'
            )::geometry, 1)))
        RETURNING
            start_marker_code, round(start_abscissa::numeric, 0)::float,
            end_marker_code, round(end_abscissa::numeric, 0)::float
    """)
    row = cursor.fetchone()
    assert row is not None
    assert list(row) == [2, 200.0, 2, 600.0]


def test_get_geometry_reference_point(rollback_db_connection: psycopg.Connection):
    """The function get_geometry_reference_point returns the point itself, the first point of a multipoint,
    or the middle of the length of a line, without the gaps between the parts of a multiline."""
    cursor = rollback_db_connection.cursor()
    cases = {
        "POINT(1 2)": "POINT(1 2)",
        "MULTIPOINT((1 2), (3 4))": "POINT(1 2)",
        "LINESTRING(0 0, 10 0)": "POINT(5 0)",
        "LINESTRING(0 0, 2 0, 2 8)": "POINT(2 3)",
        # Parts of 4 m and 6 m: the middle is at 1 m on the second part, the gap is not counted
        "MULTILINESTRING((0 0, 4 0), (10 0, 16 0))": "POINT(11 0)",
        # Line without length: its first vertex
        "LINESTRING(3 3, 3 3)": "POINT(3 3)",
    }
    for wkt, expected in cases.items():
        cursor.execute(
            "SELECT ST_AsText(road_graph.get_geometry_reference_point(ST_GeomFromText(%s, 2154)))",
            (wkt,),
        )
        row = cursor.fetchone()
        assert row is not None
        assert row[0] == expected, wkt

    # Empty or NULL geometry
    cursor.execute("""
        SELECT
            road_graph.get_geometry_reference_point(NULL::geometry) IS NULL,
            road_graph.get_geometry_reference_point('LINESTRING EMPTY'::geometry) IS NULL
    """)
    assert list(cursor.fetchone() or []) == [True, True]


def test_trigger_managed_object_road_code_drift(rollback_db_connection: psycopg.Connection):
    """The trigger trg_calculate_managed_object_references replaces the road code kept by an update
    of the geometry by the closest road, only when the feature has drifted away from its road:
    farther from it than before by more than the tolerance (10 m by default), or more than 50 m away.
    A road code changed by the update is always kept.
    The roads D62 and D279 cross at D62 13+522.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()
    cursor.execute("""
        CREATE TRIGGER trg_calculate_managed_object_references
        BEFORE INSERT OR UPDATE OF geom ON managed.demo_trees
        FOR EACH ROW EXECUTE PROCEDURE road_graph.calculate_managed_object_references()
    """)

    def point(abscissa: float, offset: float) -> str:
        """Get the WKT of the point of the road D62, at the given abscissa of the marker 13.

        :param abscissa: The abscissa from the marker 13 of the road D62
        :param offset: The offset on the right of the road
        :return: The WKT of the point
        """
        cursor.execute(
            """
            SELECT ST_AsText(
                (road_graph.get_road_point_from_reference('D62', 13, %s, %s, 'right')->>'geom')::geometry
            )
            """,
            (abscissa, offset),
        )
        row = cursor.fetchone()
        assert row is not None
        return row[0]

    def move(tree_id: int, wkt: str, road_code: Optional[str] = None) -> list:
        """Move the tree, and change its road code if given.

        :param tree_id: The id of the tree
        :param wkt: The WKT of the new point
        :param road_code: The new road code, or None to keep it
        :return: The road code, the marker code and the rounded abscissa of the tree
        """
        cursor.execute(
            """
            UPDATE managed.demo_trees
            SET geom = ST_GeomFromText(%s, 2154), road_code = Coalesce(%s, road_code)
            WHERE id = %s
            RETURNING road_code, marker_code, round(abscissa::numeric, 0)::float
            """,
            (wkt, road_code, tree_id),
        )
        row = cursor.fetchone()
        assert row is not None
        return list(row)

    # Tree of the road D279, 2.9 m from it, and 1 m from the road D62 near the crossing:
    # the road code given at the insertion is kept
    cursor.execute(
        """
        INSERT INTO managed.demo_trees (species, road_code, geom)
        VALUES ('Oak', 'D279', ST_GeomFromText(%s, 2154))
        RETURNING id, road_code
        """,
        (point(525, 1),),
    )
    row = cursor.fetchone()
    assert row is not None
    tree_id = row[0]
    assert row[1] == "D279"

    # Moved by 3 m: 5.9 m from the road D279, still closer to the road D62, but less than 10 m farther
    assert move(tree_id, point(528, 1))[0] == "D279"

    # Moved along the road D62: 21.8 m from the road D279, more than 10 m farther than before
    assert move(tree_id, point(560, 3)) == ["D62", 13, 560.0]

    # Road code changed by the user with the geometry: kept, even if the road D62 is closer
    assert move(tree_id, point(525, 1), "D279")[0] == "D279"

    # Tolerance of the session variable: 30 m, the move along the road D62 keeps the road D279
    cursor.execute("SET LOCAL road.graph.road.code.drift.tolerance TO '30'")
    assert move(tree_id, point(560, 3))[0] == "D279"
    cursor.execute("RESET road.graph.road.code.drift.tolerance")

    # More than 50 m from the road D279: replaced, even if it was already far from it
    assert move(tree_id, point(700, 0)) == ["D62", 13, 700.0]


def test_trigger_managed_line_road_and_offset_at_middle(rollback_db_connection: psycopg.Connection):
    """The trigger trg_calculate_managed_object_references calculates the road of a line without road code,
    its offset and its side at the middle of the line, and not at its start, which can be on an intersection.
    The roads D62 and D279 cross at D279 14+827.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()
    cursor.execute("""
        CREATE TRIGGER trg_calculate_managed_object_references
        BEFORE INSERT OR UPDATE OF geom ON managed.demo_safety_barriers
        FOR EACH ROW EXECUTE PROCEDURE road_graph.calculate_managed_object_references()
    """)
    # Line of the road D279 from 14+600 to the crossing, 2 m on the left,
    # digitized from the crossing: its start is on the road D62
    cursor.execute("""
        INSERT INTO managed.demo_safety_barriers (material, geom)
        SELECT
            'Metal',
            ST_Multi(ST_Reverse(ST_GeometryN((
                road_graph.get_road_substring_from_references('D279', 14, 600, 14, 827, 2, 'left')->>'geom'
            )::geometry, 1)))
        RETURNING
            road_code, start_marker_code, round(start_abscissa::numeric, 0)::float,
            end_marker_code, round(end_abscissa::numeric, 0)::float, round("offset"::numeric, 1)::float, side
    """)
    row = cursor.fetchone()
    assert row is not None
    assert list(row) == ["D279", 14, 600.0, 14, 827.0, 2.0, "left"]


def test_trigger_update_managed_object_linked_geometries(rollback_db_connection: psycopg.Connection):
    """The trigger function update_managed_object_linked_geometries updates the lines
    which were connected to the start or the end of an updated line, to keep them connected.
    The safety barrier 3 (D72, 2+100 -> 3+10) is split in two connected features:
    A (upstream, id 3) and B (downstream).
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # References of the points at 20%, 60% and 80% of the initial line
    cursor.execute("""
        SELECT
            (ref->>'marker_code')::integer, (ref->>'abscissa')::real
        FROM (
            SELECT road_graph.get_reference_from_point(
                ST_LineInterpolatePoint(ST_GeometryN(b.geom, 1), r.ratio), b.road_code
            ) AS ref, r.ratio
            FROM managed.demo_safety_barriers AS b, (VALUES (0.2), (0.6), (0.8)) AS r(ratio)
            WHERE b.id = 3
        ) AS p
        ORDER BY p.ratio
    """)
    references = cursor.fetchall()
    assert len(references) == 3

    # Triggers calculating the references of the updated line, then updating its linked lines
    cursor.execute("""
        CREATE TRIGGER trg_calculate_managed_object_references
        BEFORE INSERT OR UPDATE OF geom ON managed.demo_safety_barriers
        FOR EACH ROW EXECUTE PROCEDURE road_graph.calculate_managed_object_references()
    """)
    cursor.execute("""
        CREATE TRIGGER trg_update_managed_object_linked_geometries
        AFTER UPDATE OF geom ON managed.demo_safety_barriers
        FOR EACH ROW EXECUTE PROCEDURE road_graph.update_managed_object_linked_geometries()
    """)

    # Split the safety barrier 3 at 40% of the line: the split must not be impacted by the trigger
    cursor.execute("""
        SELECT road_graph.split_table_linestring_feature_by_point(
            'managed', 'demo_safety_barriers', 3,
            (
                SELECT ST_LineInterpolatePoint(ST_GeometryN(geom, 1), 0.4)
                FROM managed.demo_safety_barriers WHERE id = 3
            )
        )->>'status'
    """)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "success"
    cursor.execute("""
        SELECT id, start_marker_code, start_abscissa, end_marker_code, end_abscissa
        FROM managed.demo_safety_barriers
        WHERE road_code = 'D72'
        ORDER BY id
    """)
    rows = cursor.fetchall()
    assert len(rows) == 2
    feature_a, feature_b = rows
    assert feature_a[0] == 3
    feature_b_id = feature_b[0]
    # The two features are connected, and the end of B has not been modified by the split
    assert (feature_a[3], feature_a[4]) == (feature_b[1], feature_b[2])
    assert (feature_b[3], feature_b[4]) == (3, 10.0)

    def check_connected(expected_marker: int, expected_abscissa: float):
        """Check that the end of A and the start of B have the expected references,
        that they touch each other, and that the start of A and the end of B are not modified."""
        cursor.execute(
            """
            SELECT
                a.end_marker_code, round(a.end_abscissa::numeric, 1)::float,
                b.start_marker_code, round(b.start_abscissa::numeric, 1)::float,
                ST_Distance(
                    ST_EndPoint(ST_GeometryN(a.geom, ST_NumGeometries(a.geom))),
                    ST_StartPoint(ST_GeometryN(b.geom, 1))
                ),
                a.start_marker_code, round(a.start_abscissa::numeric, 1)::float,
                b.end_marker_code, round(b.end_abscissa::numeric, 1)::float
            FROM managed.demo_safety_barriers AS a, managed.demo_safety_barriers AS b
            WHERE a.id = 3 AND b.id = %s
            """,
            (feature_b_id,),
        )
        row = cursor.fetchone()
        assert row is not None
        abscissa = round(expected_abscissa, 1)
        assert list(row[0:4]) == [expected_marker, abscissa, expected_marker, abscissa]
        # The lines touch each other
        assert row[4] <= 0.05
        assert list(row[5:9]) == [2, 100.0, 3, 10.0]

    # The upstream line A is updated: the downstream line B follows its new end.
    # A is shortened to 20% of the initial line (B is extended),
    # then extended to 60% of the initial line (B is shortened)
    for marker, abscissa in references[0:2]:
        cursor.execute(
            """
            UPDATE managed.demo_safety_barriers
            SET geom = ST_Multi(ST_GeomFromGeoJSON(
                road_graph.get_road_substring_from_references(
                    'D72', 2, 100, %s::integer, %s::real, 0, 'right'
                )->>'geom'
            ))
            WHERE id = 3
            """,
            (marker, abscissa),
        )
        check_connected(marker, abscissa)

    # The downstream line B is updated: the upstream line A follows its new start.
    # B now starts at 80% of the initial line (A is extended)
    marker, abscissa = references[2]
    cursor.execute(
        """
        UPDATE managed.demo_safety_barriers
        SET geom = ST_Multi(ST_GeomFromGeoJSON(
            road_graph.get_road_substring_from_references(
                'D72', %s::integer, %s::real, 3, 10, 0, 'right'
            )->>'geom'
        ))
        WHERE id = %s
        """,
        (marker, abscissa, feature_b_id),
    )
    check_connected(marker, abscissa)


def test_add_managed_objects_triggers(rollback_db_connection: psycopg.Connection):
    """The function add_managed_objects_triggers creates the trigger calculating the references
    on every requested table, and for the line tables the trigger updating the linked lines.
    Each trigger is only created if it does not already exist.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()
    cursor.execute("UPDATE road_graph.managed_objects SET add_trigger_on_geom_change = True")
    sql = """
        SELECT schema_name, table_name, trigger_name, trigger_status
        FROM road_graph.add_managed_objects_triggers()
    """

    # First call: all the triggers are created
    cursor.execute(sql)
    assert [list(r) for r in cursor.fetchall()] == [
        ["managed", "demo_trees", "trg_calculate_managed_object_references", "created"],
        ["managed", "demo_safety_barriers", "trg_calculate_managed_object_references", "created"],
        ["managed", "demo_safety_barriers", "trg_update_managed_object_linked_geometries", "created"],
    ]

    # Second call: the triggers already exist, they are not created again
    cursor.execute(sql)
    assert [list(r) for r in cursor.fetchall()] == [
        ["managed", "demo_trees", "trg_calculate_managed_object_references", "already exists"],
        ["managed", "demo_safety_barriers", "trg_calculate_managed_object_references", "already exists"],
        ["managed", "demo_safety_barriers", "trg_update_managed_object_linked_geometries", "already exists"],
    ]

    # The triggers exist on the tables
    cursor.execute("""
        SELECT c.relname, t.tgname
        FROM pg_trigger AS t
        JOIN pg_class AS c ON c.oid = t.tgrelid
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = 'managed' AND NOT t.tgisinternal
        ORDER BY c.relname, t.tgname
    """)
    assert [list(r) for r in cursor.fetchall()] == [
        ["demo_safety_barriers", "trg_calculate_managed_object_references"],
        ["demo_safety_barriers", "trg_update_managed_object_linked_geometries"],
        ["demo_trees", "trg_calculate_managed_object_references"],
    ]

    # Not requested
    cursor.execute("UPDATE road_graph.managed_objects SET add_trigger_on_geom_change = False")
    cursor.execute(sql)
    assert [list(r) for r in cursor.fetchall()] == [
        ["managed", "demo_trees", None, "not requested"],
        ["managed", "demo_safety_barriers", None, "not requested"],
    ]


def test_update_managed_objects_algorithm_preserve_start_end_points(
    processing_provider: Provider, db_connection: psycopg.Connection
):
    """Test the algorithm Update managed objects from the road graph, with the update policy
    Update geometries, and the option Preserve start & end points when updating line geometries.

    The line follows the road D72 from 2 + 200 m to 2 + 600 m, but its references are outdated:
    2 + 100 m -> 3 + 10 m, for example after a move of the line.
    * without the option, the geometry is calculated from the stored references,
    * with the option, the references are first calculated from the start and end points of the line,
      then the geometry is calculated from them: the line keeps its start and end points.
    The database is not modified: the algorithm creates a new layer."""
    cursor = db_connection.cursor()
    cursor.execute("""
        SELECT
            ST_AsText(
                (
                    road_graph.get_road_substring_from_references('D72', 2, 200, 2, 600, 0, 'right')->>'geom'
                )::geometry
            ),
            ST_AsText(
                (
                    road_graph.get_road_substring_from_references('D72', 2, 100, 3, 10, 0, 'right')->>'geom'
                )::geometry
            )
    """)
    row = cursor.fetchone()
    assert row is not None
    line_wkt, stored_references_line_wkt = row
    db_connection.close()

    line = QgsGeometry.fromWkt(line_wkt)
    stored_references_line = QgsGeometry.fromWkt(stored_references_line_wkt)
    assert not line.isNull() and not stored_references_line.isNull()

    # Memory layer with the line and its outdated references
    layer = QgsVectorLayer(
        "MultiLineString?crs=EPSG:2154"
        "&field=id:integer&field=road_code:string"
        "&field=start_marker_code:integer&field=start_abscissa:double"
        "&field=end_marker_code:integer&field=end_abscissa:double"
        "&field=offset:double&field=side:string",
        "barriers",
        "memory",
    )
    assert layer.isValid()
    feature = QgsFeature(layer.fields())
    feature.setAttributes([1, "D72", 2, 100.0, 3, 10.0, 0.0, "right"])
    feature.setGeometry(line)
    provider = layer.dataProvider()
    assert provider is not None
    assert provider.addFeatures([feature])[0]

    alg = f"{processing_provider.id()}:update_managed_objects"

    def run(preserve_start_end_points: int) -> QgsFeature:
        output = processing.run(
            alg,
            {
                "CONNECTION_NAME": "test",
                "INPUT": layer,
                # Update geometries
                "UPDATE_POLICY": 0,
                # 0: No, 1: Yes
                "PRESERVE_START_END_POSITIONS": preserve_start_end_points,
                "OUTPUT": "TEMPORARY_OUTPUT",
            },
            feedback=LoggerProcessingFeedBack(),
        )
        assert output is not None
        output_layer = output["OUTPUT"]
        features = list(output_layer.getFeatures())
        assert len(features) == 1
        return features[0]

    def first_point(geometry: QgsGeometry) -> QgsPointXY:
        return geometry.asMultiPolyline()[0][0]

    def last_point(geometry: QgsGeometry) -> QgsPointXY:
        return geometry.asMultiPolyline()[-1][-1]

    # Without the option: the geometry is calculated from the stored references
    result = run(0)
    assert [result["start_marker_code"], result["start_abscissa"]] == [2, 100.0]
    assert [result["end_marker_code"], result["end_abscissa"]] == [3, 10.0]
    assert first_point(result.geometry()).distance(first_point(stored_references_line)) < 0.05
    assert last_point(result.geometry()).distance(last_point(stored_references_line)) < 0.05

    # With the option: the references are calculated from the line start and end points,
    # and the line keeps its start and end points
    result = run(1)
    assert result["start_marker_code"] == 2
    assert abs(result["start_abscissa"] - 200) < 0.05
    assert result["end_marker_code"] == 2
    assert abs(result["end_abscissa"] - 600) < 0.05
    assert first_point(result.geometry()).distance(first_point(line)) < 0.05
    assert last_point(result.geometry()).distance(last_point(line)) < 0.05


def test_changes_on_marker_and_edge_geometry():
    """Update a marker a road_edge geometry to prepare the test merge"""

    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Move the marker 9 of the road D138B northward
    sql_update = """
    UPDATE road_graph_editing.markers
    SET geom = ST_GeomFromText('POINT(473354 6895185)', 2154)
    WHERE road_code = 'D138B' AND code = 9
    ;

    UPDATE road_graph_editing.edges
    SET geom = ST_GeomFromText(
    """
    sql_update += "'LINESTRING(473695.4 6895584,473658.3 6895577.2,473644.3 6895574.3,473634.3 6895569.4,473631.2 6895565.4,473629.2 6895558.4,473626 6895534.5,473623.9 6895521.5,473621.9 6895515.5,473616.8 6895509.5,473604.8 6895503.6,473592.7 6895494.7,473573.6 6895475.8,473537.3 6895440.1,473497 6895391.3,473419.2 6895279.8,473353.5 6895185.3,473336.3 6895157.4,473318.1 6895121.5,473303.9 6895089.6,473296.7 6895065.6,473288.5 6895031.7,473281.3 6895009.7,473274.2 6894994.8,473252.9 6894954.9,473249.9 6894950.9,473234.7 6894923,473204.4 6894876.2,473104.4 6894871.7,473084.2 6894836.8,473067.9 6894798.9,473050.6 6894763,473103.1 6894690.9,473055.6 6894624.2,473025.3 6894577.4,473015.2 6894558.5,472998.9 6894519.6,472988.8 6894501.7,472980.7 6894491.7,472971.6 6894480.8,472943.4 6894457,472856.9 6894383.6,472810.6 6894343.9,472799.5 6894331.9,472775.3 6894297.1,472726.7 6894211.4,472699.4 6894164.6,472689.2 6894146.7,472679.1 6894126.7,472673.9 6894103.8,472668.7 6894070.8,472660.1 6893987.8,472654.6 6893913.9,472650.3 6893859.9,472650.1 6893839.9,472653.9 6893808.8,472661.5 6893755.8,472674.1 6893686.7,472681.8 6893642.6,472683.6 6893621.6,472684.4 6893590.6,472677 6893524.6,472667.6 6893476.7,472655.4 6893440.8,472644.1 6893406.8,472642 6893386.8,472641.8 6893364.8,472640.8 6893357.9,472625.5 6893323,472595 6893246.1,472584.8 6893222.2,472564.6 6893189.3,472542.4 6893155.5,472504.1 6893109.8,472477.9 6893084.9,472443.6 6893049.2,472340.9 6892948.8,472240.2 6892848.5,472149.6 6892761.1,472117.3 6892727.4,472104.3 6892714.4,472087.4 6892691.8,472073.1 6892670.9,472065.3 6892659.6,472059.9 6892651.4,472055.8 6892643.7,472050.4 6892632.5,472046.1 6892622.8,472042 6892610.9,472039.5 6892600.8,472037.8 6892592.2,472036.6 6892583.7,472036.2 6892575.5,472036.2 6892568.6,472036.8 6892561,472038 6892554.2,472040 6892544.6,472042.2 6892535.9,472045.4 6892526.5,472060.1 6892494.9,472064.7 6892485,472068.4 6892476.5,472072 6892465.9,472074.2 6892454.7,472076.9 6892439.4,472078.2 6892431.1,472078.8 6892422.5,472078 6892414.6,472076.6 6892403.3,472074.4 6892392.8,472068.5 6892361.7,472067.2 6892352.2,472065.1 6892344.9,472062.8 6892338.1,472059.8 6892331.2,472055.9 6892322.2,472051.3 6892313.5,472042.2 6892297.9,472037.8 6892289.8,472035.7 6892284.6,472033.8 6892278.8,472031 6892268.1,472029.2 6892260.1,472027.09 6892255.9)'"  # noqa: E501
    sql_update += """, 2154)
    WHERE road_code = 'D138B' AND start_marker = 8 AND end_marker = 12
    RETURNING id
    ;
    """
    check = False
    try:
        data = connection.executeSql(sql_update)
        check = True
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # No assertions, data will be changed only afterwards when merging the editing session data
    assert check is True
    assert len(data) == 1
    assert data[0] is not None
    assert data[0][0] > 0


def test_merge_editing_session_data():
    """Test the function merge_editing_session_data
    which merges the data of an editing session
    into the main tables of the road graph schema
    """
    # Get PostgreSQL connection
    connection_name = "test"
    connection = get_required_postgis_connection(connection_name)

    # Get the hash of all the edges of the road_graph_editing schema
    # We control only the edges
    sql = """
        WITH
        s AS (
            SELECT
                s.logged_ids->'edges' AS edge_ids
            FROM road_graph.editing_sessions AS s
            WHERE s.id = 1
        ),
        ids AS (
            SELECT j.key::integer AS id
            FROM s, jsonb_each_text(edge_ids) AS j
            WHERE j.value IN ('I', 'U')
        )
        SELECT
            md5(
            jsonb_agg(
                to_jsonb(e.*) - 'created_at' - 'updated_at' - 'uid'
                ORDER BY e.id
            )::json::text
            )
            AS hash,
            json_agg(i.id ORDER BY i.id) AS ids
        FROM road_graph_editing.edges AS e
        JOIN ids AS i
        ON i.id = e.id
        ;
    """
    try:
        connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    hash = None
    ids = None
    for a in data:
        hash = a[0] if a else None
        ids = json.loads(a[1]) if a else None

    # Checks
    assert ids is not None
    # do not compare the ids as they can change depending on the database state
    assert len(ids) == 22
    assert hash is not None

    # Store the hash to be able to compare the data after the merge
    before_hash = hash
    # This hash will be compared with the hash of the edges
    # of the road_graph schema after merging the editing session data

    # Get managed objects data before merging the editing session data
    sql = """
        SELECT
            id, species, road_code, marker_code, abscissa, side, "offset", cumulative
        FROM managed.demo_trees
        ORDER BY id
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    trees = []
    for a in data:
        trees.append(a if a else None)

    # Check the number of trees
    assert len(trees) == 7
    assert trees is not None
    assert trees[0] is not None
    assert trees[1] is not None
    assert trees[2] is not None
    assert trees[3] is not None
    assert trees[4] is not None
    assert trees[5] is not None
    assert trees[6] is not None
    assert trees[0:7] == [
        [1, "oak", "D152", 9, 493.16, "left", 8.19, 9607.04],
        [2, "Pine", "D152", 11, 254.87, "right", 9.36, 11381.35],
        [3, "Oak", "D138B", 8, 612.09, "right", 11.4, 369.09],
        [4, "Palm", "D138", 8, 587.48, "right", 16.32, 8602.14],
        [5, "Palm", "D613", 43, 450.53, "left", 6.83, 42395.26],
        [6, "Oak", "D138", 8, 69.01, "left", 4.63, 8084.04],
        [7, "Pine", "D138", 8, 971.62, "left", 0.9, 8986.28],
    ]

    # Merge editing session data into the main tables of the road graph schema
    sql = """
        SELECT road_graph.merge_editing_session_data(1);
    """
    try:
        connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))

    # Get the hash of all the edges of road_graph schema after merging the editing session data
    sql = f"""
        SELECT
            md5(
            jsonb_agg(
                to_jsonb(e.*) - 'created_at' - 'updated_at' - 'uid'
                ORDER BY e.id
            )::json::text
            )
            AS hash,
            json_agg(e.id ORDER BY e.id) AS ids
        FROM road_graph.edges AS e
        WHERE e.id IN ( {", ".join([str(i) for i in ids])} )
        ;
    """
    try:
        connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    hash = None
    ids = None
    for a in data:
        hash = a[0] if a else None
        ids = json.loads(a[1]) if a else None

    # Checks
    assert ids is not None
    assert len(ids) == 22
    assert hash is not None
    assert hash == before_hash

    # Check the managed objects have been modified by the merge of the editing session data
    sql = """
        SELECT
            id, species, road_code, marker_code, abscissa,
            Coalesce(side, 'right'), Coalesce("offset", 0.0),
            cumulative
        FROM managed.demo_trees
        ORDER BY id
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    trees = []
    for a in data:
        trees.append(a if a else None)

    # Check the number of trees
    assert len(trees) == 7
    assert trees is not None
    assert trees[0] is not None
    assert trees[1] is not None
    assert trees[2] is not None
    assert trees[3] is not None
    assert trees[4] is not None
    assert trees[5] is not None
    assert trees[6] is not None
    # The tree 4 was near an edge, but it has been deleted
    # The calculated references must be None now
    # But the road_code is always kept
    assert trees[0:7] == [
        [1, "oak", "D152", 9, 493.15, "left", 8.19, 9599.02],
        [2, "Pine", "D152", 11, 254.87, "right", 9.36, 11363.35],
        [3, "Oak", "D138B", 8, 612.09, "right", 11.4, 369.09],
        [4, "Palm", "D138", None, None, "right", 0.0, None],
        [5, "Palm", "D613", 43, 450.53, "left", 6.83, 42395.26],
        [6, "Oak", "D138", 8, 29.18, "left", 4.63, 8084.04],
        [7, "Pine", "D138", 8, 202.8, "right", 18.09, 8257.66],
    ]

    # safety barriers table: check the geometries have been updated
    sql = """
        SELECT
            id, ST_AsText(ST_ReducePrecision(geom, 0.1), 2) AS wkt,
            road_code, start_marker_code, start_abscissa,
            end_marker_code, end_abscissa, "offset", side
        FROM managed.demo_safety_barriers
        ORDER BY id
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    barriers = []
    for a in data:
        barriers.append(a if a else None)
    # Check the number of barriers
    assert len(barriers) == 4
    assert barriers[0] is not None
    assert barriers[1] is not None
    assert barriers[2] is not None
    assert barriers[3] is not None
    assert barriers[3] == [
        4,
        "MULTILINESTRING((473276.8 6895000.2,473274.2 6894994.8,473252.9 "
        "6894954.9,473249.9 6894950.9,473234.7 6894923,473204.4 6894876.2,473104.4 "
        "6894871.7,473084.2 6894836.8,473067.9 6894798.9,473050.6 6894763,473103.1 "
        "6894690.9,473055.6 6894624.2,473026.9 6894579.8))",
        "D138B",
        9,
        201.64,
        9,
        790.79,
        0.0,
        "right",
    ]

    # Check the view road_graph.v_managed_objects has been updated
    sql = """
        SELECT
            id,
            array_to_string(last_updated_objects_ids, ',') AS last_updated_objects_ids
        FROM road_graph.v_managed_objects
        WHERE schema_name = 'managed' AND table_name = 'demo_trees'
        AND schema_name != 'aucune'
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    result = None
    for a in data:
        result = a if a else None
    assert result is not None
    assert result[0] == 1
    assert result[1] == "1,2,4,6,7"

    # Check the materialized view road_graph.vm_managed_objects
    # has been refreshed at the end of the merge
    sql = """
        SELECT
            id,
            array_to_string(last_updated_objects_ids, ',') AS last_updated_objects_ids,
            ST_GeometryType(geom) AS geometry_type
        FROM road_graph.vm_managed_objects
        WHERE schema_name = 'managed' AND table_name = 'demo_trees'
    """
    try:
        data = connection.executeSql(sql)
    except QgsProviderConnectionException as e:
        raise QgsProcessingException(str(e))
    result = None
    for a in data:
        result = a if a else None
    assert result is not None
    assert result[0] == 1
    assert result[1] == "1,2,4,6,7"
    assert result[2] == "ST_MultiPolygon"


def test_merge_editing_session_updates_only_impacted_managed_objects(
    rollback_db_connection: psycopg.Connection,
):
    """When an editing session is merged, only the managed objects which may be impacted
    by the modifications are updated (function get_editing_session_impacts).
    The edge 912 of the road D152 is located upstream of the trees 1 and 2, far from them.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    sql_trees = """
        SELECT id, road_code, marker_code, abscissa, cumulative
        FROM managed.demo_trees
        ORDER BY id
    """
    cursor.execute(sql_trees)
    trees_before = cursor.fetchall()
    assert len(trees_before) == 7

    def create_editing_session() -> int:
        cursor.execute("""
            INSERT INTO road_graph.editing_sessions (label, author, geom)
            SELECT 'test impacts', 'test', ST_Buffer(e.geom, 100)
            FROM road_graph.edges AS e
            WHERE e.id = 912
            RETURNING id
        """)
        row = cursor.fetchone()
        assert row is not None
        cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (row[0],))
        return row[0]

    def get_impacts(session_id: int) -> list:
        cursor.execute("SELECT road_graph.get_editing_session_impacts(%s)", (session_id,))
        row = cursor.fetchone()
        assert row is not None
        return row[0]

    # 1. The edge is split by a node: the geometry of the road does not change
    session_id = create_editing_session()
    cursor.execute("""
        INSERT INTO road_graph_editing.nodes (geom)
        SELECT ST_LineInterpolatePoint(e.geom, 0.5)
        FROM road_graph_editing.edges AS e
        WHERE e.id = 912
    """)
    impacts = get_impacts(session_id)
    assert len(impacts) == 1
    assert impacts[0]["road_code"] == "D152"
    assert impacts[0]["whole_road"] is False
    assert impacts[0]["geometry_changed"] is False
    assert impacts[0]["start_marker_code"] == 2
    assert impacts[0]["marker_ranges"] == []

    # The issues of the editing session are stored: the table is emptied by the merge
    cursor.execute("SELECT road_graph_editing.refresh_graph_issues(ARRAY['G04'])")
    assert fetch_one(cursor)[0] > 0

    cursor.execute("SELECT road_graph.merge_editing_session_data(%s)", (session_id,))
    cursor.execute(sql_trees)
    assert cursor.fetchall() == trees_before
    cursor.execute("SELECT count(*) FROM road_graph_editing.graph_issues")
    assert fetch_one(cursor)[0] == 0

    # No tree has been updated: the list of the trees updated by the previous merge is emptied
    sql_last_updated = """
        SELECT last_updated_objects_ids
        FROM road_graph.managed_objects
        WHERE schema_name = 'managed' AND table_name = 'demo_trees'
    """
    cursor.execute(sql_last_updated)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == []

    # 2. A vertex of the edge is moved: the road is longer.
    # The cumulative distances of the trees 1 and 2 located downstream change,
    # but not their markers and abscissas, measured from markers located downstream of the edge
    session_id = create_editing_session()
    cursor.execute("""
        UPDATE road_graph_editing.edges
        SET geom = ST_SetPoint(
            geom, ST_NPoints(geom) / 2,
            ST_Translate(ST_PointN(geom, ST_NPoints(geom) / 2 + 1), 20, 20)
        )
        WHERE id = 912
    """)
    impacts = get_impacts(session_id)
    assert len(impacts) == 1
    assert impacts[0]["road_code"] == "D152"
    assert impacts[0]["geometry_changed"] is True

    cursor.execute("SELECT road_graph.merge_editing_session_data(%s)", (session_id,))
    cursor.execute(sql_trees)
    trees_after = cursor.fetchall()
    for before, after in zip(trees_before, trees_after):
        if before[0] in (1, 2):
            # Same marker and abscissa, greater cumulative distance
            assert after[0:4] == before[0:4]
            assert after[4] > before[4]
        else:
            assert after == before

    cursor.execute(sql_last_updated)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == [1, 2]


def test_get_managed_object_geometry_from_references(rollback_db_connection: psycopg.Connection):
    """The geometry of a managed object which cannot be calculated from its references
    returns NULL with a warning, instead of cancelling the update of all the objects"""
    cursor = rollback_db_connection.cursor()

    # Line: the end references are before the start references
    cursor.execute("""
        SELECT road_graph.get_managed_object_geometry_from_references(
            'D152', 9, 500::real, 9, 100::real, 0::real, 'right'
        )
    """)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] is None

    # Line with valid references
    cursor.execute("""
        SELECT ST_GeometryType(ST_GeomFromGeoJSON(
            road_graph.get_managed_object_geometry_from_references(
                'D152', 9, 100::real, 9, 500::real, 0::real, 'right'
            )->'geom'
        ))
    """)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "ST_MultiLineString"

    # Point: no end references
    cursor.execute("""
        SELECT ST_GeometryType(ST_GeomFromGeoJSON(
            road_graph.get_managed_object_geometry_from_references(
                'D152', 9, 100::real, NULL, NULL, 0::real, 'right'
            )->'geom'
        ))
    """)
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == "ST_Point"


def test_functions_search_path(rollback_db_connection: psycopg.Connection):
    """Check the search_path and the other settings set as property of the functions,
    in the production and editing schemas.
    The functions called from outside the plugin must work even if the search_path of the caller
    does not contain public, where PostGIS is installed.
    The schema road_graph must not be in the search_path of the functions installed in the editing schema,
    except for merge_editing_session_data which works on the production schema.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    expected = {
        # Functions called from outside the plugin, which only read data
        "calculate_managed_object_references": "search_path=public",
        # The checks of the road graph are not compiled by the JIT: PostGIS functions have high costs,
        # which trigger the JIT compilation of short queries
        "check_graph": "search_path=public | jit=off",
        "fix_graph_issue": "jit=off",
        "fix_stored_graph_issue": "jit=off",
        "refresh_graph_issues": "jit=off",
        "reorder_multilinestring_parts": "jit=off",
        "get_managed_object_geometry_from_references": "search_path=public",
        "get_geometry_reference_point": "search_path=public",
        "get_line_extremity_reference": "search_path=public",
        "get_merged_geom_from_table_and_ids": "search_path=public",
        "get_reference_from_point": "search_path=public",
        "get_road_linear_objects": "search_path=public",
        "get_road_point_from_reference": "search_path=public",
        "get_road_sections_from_snapped_line": "search_path=public",
        "get_road_start_edge": "search_path=public",
        "locate_point_on_road_line": "search_path=public",
        "get_road_substring_from_references": "search_path=public",
        "get_snapped_line_from_track": "search_path=public",
        "get_spatial_road": "search_path=public",
        # SECURITY DEFINER functions
        "copy_data_to_editing_session": "search_path=public, pg_temp",
        "drop_editing_session": "search_path=public, pg_temp",
        "merge_editing_session_data": "search_path=road_graph, public",
        "toggle_foreign_key_constraints": "search_path=public, pg_temp",
    }
    for schema in ("road_graph", "road_graph_editing"):
        cursor.execute(
            """
            SELECT p.proname, array_to_string(p.proconfig, ' | ')
            FROM pg_proc AS p
            JOIN pg_namespace AS n ON n.oid = p.pronamespace
            WHERE n.nspname = %s
            AND p.proconfig IS NOT NULL
            ORDER BY p.proname
            """,
            (schema,),
        )
        assert dict(cursor.fetchall()) == expected, schema

    # All the SECURITY DEFINER functions have a search_path
    cursor.execute("""
        SELECT n.nspname, p.proname
        FROM pg_proc AS p
        JOIN pg_namespace AS n ON n.oid = p.pronamespace
        WHERE n.nspname IN ('road_graph', 'road_graph_editing')
        AND p.prosecdef
        AND p.proconfig IS NULL
    """)
    assert cursor.fetchall() == []

    # The functions work with a search_path without public:
    # the PostGIS functions used in the query are prefixed by public
    cursor.execute("SET LOCAL search_path TO pg_catalog")
    cursor.execute("""
        SELECT
            road_graph.get_reference_from_point(
                public.ST_PointFromText('POINT(447899.527 6905276.755)', 2154), 'D613', False
            )->>'road_code',
            public.ST_GeometryType(
                public.ST_GeomFromGeoJSON(
                    road_graph.get_road_substring_from_references('D72', 2, 100, 3, 10, 0, 'right')->>'geom'
                )
            ),
            public.ST_GeometryType(
                public.ST_GeomFromGeoJSON(
                    road_graph.get_road_point_from_reference('D72', 2, 100, 0, 'right')->>'geom'
                )
            )
    """)
    row = cursor.fetchone()
    assert row is not None
    assert list(row) == ["D613", "ST_MultiLineString", "ST_Point"]


def test_check_graph_architecture(rollback_db_connection: psycopg.Connection):
    """The function check_graph runs the checks listed in the table glossary_graph_check,
    with their default options overridden by the given options.
    The function fix_graph_issue runs the fix actions, only in the editing schema.
    A test check T99 and its fix action are created for the test.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # The function of each check exists
    cursor.execute("""
        SELECT g.code, g.function_name, to_regproc('road_graph.' || g.function_name) IS NOT NULL
        FROM road_graph.glossary_graph_check AS g
    """)
    for check_code, function_name, function_exists in cursor.fetchall():
        assert function_exists, f"{check_code}: function {function_name} not found"

    # Test check returning one issue with its options, in the production and editing schemas,
    # and its fix action in the editing schema
    for schema in ("road_graph", "road_graph_editing"):
        cursor.execute(f"""
            CREATE FUNCTION {schema}.check_graph_test(_road_codes text[], _options jsonb)
            RETURNS TABLE(
                check_code text, check_title text, severity text, road_code text,
                edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb,
                fix_action text, fix_params jsonb, geom geometry, geom_detail geometry
            )
            LANGUAGE sql AS $$
                SELECT
                    'T99', 'Test check', 'warning', 'D72', ARRAY[1], NULL::integer[], NULL::integer[],
                    _options, 'test', jsonb_build_object('value', 1),
                    ST_SetSRID(ST_MakePoint(0, 0), 2154), NULL::geometry
            $$
        """)
        cursor.execute(f"""
            CREATE FUNCTION {schema}.fix_graph_test(_params jsonb) RETURNS jsonb
            LANGUAGE sql AS $$
                SELECT jsonb_build_object('status', 'success', 'message', '{schema} ' || (_params->>'value'))
            $$
        """)
    cursor.execute("""
        INSERT INTO road_graph.glossary_graph_check (
            code, title, severity, function_name, fix_actions, default_options
        )
        VALUES ('T99', 'Test check', 'warning', 'check_graph_test', ARRAY['test'], '{"tolerance": 1}')
    """)

    # The checks are run on the production and editing schemas, with the default options
    for schema in ("road_graph", "road_graph_editing"):
        cursor.execute(f"SELECT id, check_code, details FROM {schema}.check_graph(ARRAY['T99'])")
        assert cursor.fetchall() == [(1, "T99", {"tolerance": 1})]

    # The ids follow each other when several checks are run
    cursor.execute("SELECT count(*), count(DISTINCT id), min(id), max(id) FROM road_graph.check_graph()")
    row = cursor.fetchone()
    assert row is not None
    assert row[0] == row[1] == row[3]
    assert row[2] == 1

    # The given options override the default options
    cursor.execute("""
        SELECT details
        FROM road_graph.check_graph(ARRAY['T99'], NULL, '{"T99": {"tolerance": 5, "other": true}}')
    """)
    assert cursor.fetchall() == [({"tolerance": 5, "other": True},)]

    # An inactive check is only run if it is asked
    cursor.execute("UPDATE road_graph.glossary_graph_check SET is_active = False WHERE code = 'T99'")
    cursor.execute("SELECT count(*) FROM road_graph.check_graph() WHERE check_code = 'T99'")
    assert cursor.fetchone() == (0,)
    cursor.execute("SELECT count(*) FROM road_graph.check_graph(ARRAY['T99'])")
    assert cursor.fetchone() == (1,)

    # The fix action is run in the editing schema
    cursor.execute("SELECT road_graph_editing.fix_graph_issue('test', '{\"value\": 1}')")
    assert cursor.fetchone() == ({"status": "success", "message": "road_graph_editing 1"},)

    # The issues cannot be fixed in the production schema
    cursor.execute("SELECT road_graph.fix_graph_issue('test', '{}')")
    row = cursor.fetchone()
    assert row is not None
    assert row[0]["status"] == "error"
    assert "must be fixed in an editing session" in row[0]["message"]

    # Unknown action in the editing schema
    cursor.execute("SELECT road_graph_editing.fix_graph_issue('unknown_action', '{}')")
    assert cursor.fetchone() == (
        {"status": "error", "message": "Unknown action to fix the road graph: 'unknown_action'"},
    )

    # The function of the check must exist
    cursor.execute("UPDATE road_graph.glossary_graph_check SET function_name = 'missing' WHERE code = 'T99'")
    with pytest.raises(psycopg.errors.RaiseException, match="function missing of the road graph check T99"):
        cursor.execute("SELECT * FROM road_graph.check_graph(ARRAY['T99'])")
    rollback_db_connection.rollback()

    # An unknown check raises an exception
    with pytest.raises(psycopg.errors.RaiseException, match="Unknown road graph checks: XX"):
        cursor.execute("SELECT * FROM road_graph.check_graph(ARRAY['XX'])")
    rollback_db_connection.rollback()


def test_check_graph_algorithms(processing_provider: Provider):
    """The Processing algorithm Check the road graph returns the issues of the production schema
    in temporary layers, and stores the issues of the editing session in the table of the issues,
    displayed by two layers added to the project. The algorithm Fix the road graph issues fixes them."""
    project = QgsProject.instance()
    check_algorithm = f"{processing_provider.id()}:check_graph"
    fix_algorithm = f"{processing_provider.id()}:fix_graph_issues"

    # Production schema: temporary layers
    output = processing.run(
        check_algorithm,
        {
            "CONNECTION_NAME": "test",
            "SCHEMA": 1,
            "OUTPUT_POINTS": "TEMPORARY_OUTPUT",
            "OUTPUT_LINES": "TEMPORARY_OUTPUT",
        },
        feedback=LoggerProcessingFeedBack(),
    )
    assert output is not None
    points = output["OUTPUT_POINTS"]
    lines = output["OUTPUT_LINES"]
    assert points.crs().authid() == "EPSG:2154"
    assert points.geometryType() == Qgis.GeometryType.Point
    assert lines.geometryType() == Qgis.GeometryType.Line
    expected_fields = [
        "id",
        "schema_name",
        "check_code",
        "check_title",
        "severity",
        "road_code",
        "edge_ids",
        "node_ids",
        "marker_ids",
        "details",
        "fix_action",
        "fix_params",
        "fix_status",
        "fix_message",
    ]
    assert points.fields().names() == expected_fields
    assert lines.fields().names() == expected_fields
    for feature in points.getFeatures():
        assert feature["schema_name"] == "road_graph"

    # Set up of the issues layers, done when they are loaded in the project:
    # actions run by the plugin, translated labels of the values, style
    setup_issues_layer(points, "test", "run_1")
    assert points.customProperty(ISSUES_RUN_PROPERTY) == "run_1"
    commands = [action.command() for action in points.actions().actions()]
    assert len(commands) == 3
    for name in ISSUE_ACTIONS:
        assert any(f"'{name}'" in command for command in commands)
    assert points.editorWidgetSetup(points.fields().indexOf("fix_status")).type() == "ValueMap"
    assert isinstance(points.renderer(), QgsRuleBasedRenderer)
    assert len(points.renderer().rootRule().children()) == 3
    # A second set up does not duplicate the actions
    setup_issues_layer(points, "test", "run_1")
    assert len(points.actions().actions()) == 3

    # The issues of the production schema cannot be fixed
    with pytest.raises(QgsProcessingException, match="must be fixed in the editing session"):
        processing.run(fix_algorithm, {"CONNECTION_NAME": "test", "INPUT": points})

    # Editing session around an issue G01: the issues are stored in the table,
    # displayed by two layers added to the project
    connection = get_required_postgis_connection("test")
    data = connection.executeSql("""
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'Algorithms test', 'test', ST_Envelope(ST_Buffer(i.geom, 300))
        FROM road_graph.check_graph(ARRAY['G01']) AS i
        ORDER BY i.id
        LIMIT 1
        RETURNING id
    """)
    editing_session_id = data[0][0]
    connection.executeSql(f"SELECT road_graph.copy_data_to_editing_session({editing_session_id})")
    params = {"CONNECTION_NAME": "test", "SCHEMA": 0}
    try:
        output = processing.run(check_algorithm, params, feedback=LoggerProcessingFeedBack())
        assert output is not None
        assert "OUTPUT_POINTS" not in output
        layers = editing_schema_layers(project, "graph_issues")
        assert len(layers) == 2
        points = next(layer for layer in layers if layer.geometryType() == Qgis.GeometryType.Point)
        assert len(points.actions().actions()) == 3
        issue_ids = sorted(feature["id"] for feature in points.getFeatures())
        assert issue_ids

        # A second run keeps the ids of the issues found again, and does not add the layers again
        processing.run(check_algorithm, params, feedback=LoggerProcessingFeedBack())
        assert len(editing_schema_layers(project, "graph_issues")) == 2
        assert sorted(feature["id"] for feature in points.getFeatures()) == issue_ids

        # Fix the issues of the editing session: the fixed issues are deleted by the new check of their roads
        output = processing.run(
            fix_algorithm,
            {"CONNECTION_NAME": "test", "INPUT": points},
            feedback=LoggerProcessingFeedBack(),
        )
        assert output is not None
        assert output["ERRORS"] == 0
    finally:
        project.removeMapLayers([layer.id() for layer in editing_schema_layers(project, "graph_issues")])
        connection.executeSql(f"SELECT road_graph.drop_editing_session({editing_session_id})")

    # Invalid options
    with pytest.raises(QgsProcessingException, match="must be a JSON object"):
        processing.run(
            f"{processing_provider.id()}:check_graph",
            {
                "CONNECTION_NAME": "test",
                "SCHEMA": 0,
                "OPTIONS": "[1, 2]",
                "OUTPUT_POINTS": "TEMPORARY_OUTPUT",
                "OUTPUT_LINES": "TEMPORARY_OUTPUT",
            },
            feedback=LoggerProcessingFeedBack(),
        )


def test_check_graph_crossing_edges(rollback_db_connection: psycopg.Connection):
    """Check G01: edges crossing or touching each other without being split by a node.
    The test data contain many crossings of roads on bridges, and some roads arriving on another road
    without splitting it. The issues are fixed in an editing session created around one of them.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Issues of the production schema: the edges touching each other must be cut,
    # the action for the edges crossing each other must be chosen (bridges)
    cursor.execute("""
        SELECT details->>'crossing_type', fix_action, count(*)
        FROM road_graph.check_graph(ARRAY['G01'])
        GROUP BY 1, 2
        ORDER BY 1, 2
    """)
    counts = {(row[0], row[1]): row[2] for row in cursor.fetchall()}
    assert set(counts.keys()) == {("crossing", None), ("touching", "cut_edges")}

    # The option crossing_fix_action gives the action for the edges crossing each other
    cursor.execute("""
        SELECT DISTINCT fix_action
        FROM road_graph.check_graph(ARRAY['G01'], NULL, '{"G01": {"crossing_fix_action": "mark_as_bridge"}}')
        WHERE details->>'crossing_type' = 'crossing'
    """)
    assert cursor.fetchall() == [("mark_as_bridge",)]
    with pytest.raises(psycopg.errors.RaiseException, match="crossing_fix_action of the check G01"):
        cursor.execute("""
            SELECT * FROM road_graph.check_graph(ARRAY['G01'], NULL, '{"G01": {"crossing_fix_action": "x"}}')
        """)
    rollback_db_connection.rollback()

    # The road codes filter keeps the issues of the given roads
    cursor.execute("""
        SELECT DISTINCT d.road_code
        FROM road_graph.check_graph(ARRAY['G01'], ARRAY['D613']) AS i,
        jsonb_array_elements_text(i.details->'road_codes') AS d(road_code)
    """)
    assert "D613" in [row[0] for row in cursor.fetchall()]

    # Editing session around a touching issue with crossing issues nearby
    cursor.execute("""
        WITH issues AS (
            SELECT * FROM road_graph.check_graph(ARRAY['G01'])
        ),
        touching AS (
            SELECT t.geom
            FROM issues AS t
            WHERE t.details->>'crossing_type' = 'touching'
            ORDER BY (
                SELECT count(*) FROM issues AS c
                WHERE c.details->>'crossing_type' = 'crossing' AND ST_DWithin(c.geom, t.geom, 300)
            ) DESC, t.id
            LIMIT 1
        )
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G01 test', 'test', ST_Envelope(ST_Buffer(t.geom, 300))
        FROM touching AS t
        RETURNING id
    """)
    row = cursor.fetchone()
    assert row is not None
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (row[0],))

    def editing_issues() -> list:
        """Get the issues G01 of the editing session, inside its polygon."""
        cursor.execute("""
            SELECT i.details->>'crossing_type', i.fix_params, i.edge_ids
            FROM road_graph_editing.check_graph(ARRAY['G01']) AS i
            JOIN road_graph.editing_sessions AS s ON ST_Intersects(s.geom, i.geom)
            WHERE s.label = 'G01 test'
            ORDER BY i.id
        """)
        return cursor.fetchall()

    issues = editing_issues()
    touching = [i for i in issues if i[0] == "touching"]
    crossing = [i for i in issues if i[0] == "crossing"]
    assert touching
    assert len(crossing) >= 2

    def fix(action: str, params: dict) -> dict:
        """Fix an issue in the editing session."""
        cursor.execute("SELECT road_graph_editing.fix_graph_issue(%s, %s)", (action, json.dumps(params)))
        row = cursor.fetchone()
        assert row is not None
        return row[0]

    # Touching edges: the edge is split by the existing node, then the issue is skipped
    result = fix("cut_edges", touching[0][1])
    assert result["status"] == "success", result
    assert fix("cut_edges", touching[0][1])["status"] == "skipped"

    # Crossing edges connected: a node is created and the two edges are split
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges")
    edges_count = fetch_one(cursor)[0]
    result = fix("cut_edges", crossing[0][1])
    assert result["status"] == "success", result
    assert "new node" in result["message"]
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges")
    assert fetch_one(cursor)[0] == edges_count + 2

    # Crossing edges on a bridge: only the given edge is marked
    params = dict(crossing[1][1], edge_id=crossing[1][2][0])
    result = fix("mark_as_bridge", params)
    assert result["status"] == "success", result
    cursor.execute(
        "SELECT id, no_intersection_cutting FROM road_graph_editing.edges WHERE id = ANY(%s) ORDER BY id",
        (crossing[1][2],),
    )
    assert [r[1] for r in cursor.fetchall()] == [True, False]
    assert fix("mark_as_bridge", params)["status"] == "skipped"

    # The fixed issues are not found anymore
    remaining = [i[1]["point"] for i in editing_issues()]
    for issue in (touching[0], crossing[0], crossing[1]):
        assert issue[1]["point"] not in remaining

    # The production schema is not modified
    cursor.execute("SELECT count(*) FROM road_graph.check_graph(ARRAY['G01'])")
    assert fetch_one(cursor)[0] == sum(counts.values())


def test_graph_issues_actions(processing_provider: Provider, monkeypatch: pytest.MonkeyPatch):
    """The actions of the layers of the issues of the editing session fix an issue with a right click:
    the roads of the issue are checked again, so the fixed issue is deleted. They also select the edges
    of an issue. An editing session is created around an issue G01, then dropped at the end of the test:
    the table of the issues is then empty."""
    connection = get_required_postgis_connection("test")
    project = QgsProject.instance()

    # Editing session around a touching issue G01, with crossing issues nearby
    data = connection.executeSql("""
        WITH issues AS (
            SELECT * FROM road_graph.check_graph(ARRAY['G01'])
        ),
        touching AS (
            SELECT t.geom
            FROM issues AS t
            WHERE t.details->>'crossing_type' = 'touching'
            ORDER BY (
                SELECT count(*) FROM issues AS c
                WHERE c.details->>'crossing_type' = 'crossing' AND ST_DWithin(c.geom, t.geom, 300)
            ) DESC, t.id
            LIMIT 1
        )
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'Actions test', 'test', ST_Envelope(ST_Buffer(t.geom, 300))
        FROM touching AS t
        RETURNING id
    """)
    editing_session_id = data[0][0]
    connection.executeSql(f"SELECT road_graph.copy_data_to_editing_session({editing_session_id})")

    # Edges layer of the editing session
    uri = QgsDataSourceUri(connection.uri())
    uri.setDataSource("road_graph_editing", "edges", "geom", "", "id")
    edges_layer = QgsVectorLayer(uri.uri(), "edges copie", "postgres")
    assert edges_layer.isValid()
    project.addMapLayer(edges_layer)

    try:
        # Issues of the editing session, displayed by the layers added to the project
        processing.run(
            f"{processing_provider.id()}:check_graph",
            {"CONNECTION_NAME": "test", "SCHEMA": 0, "CHECKS": "G01"},
            feedback=LoggerProcessingFeedBack(),
        )
        points = next(
            layer
            for layer in editing_schema_layers(project, "graph_issues")
            if layer.geometryType() == Qgis.GeometryType.Point
        )
        issues = list(points.getFeatures())
        touching = next(f for f in issues if json_dict(f["details"])["crossing_type"] == "touching")
        crossings = [f for f in issues if json_dict(f["details"])["crossing_type"] == "crossing"]
        assert len(crossings) >= 2

        def issue_values(issue_id: int) -> Optional[list]:
            """Get the fix action, status and message of an issue, or None if it has been deleted."""
            feature = next((f for f in points.getFeatures() if f["id"] == issue_id), None)
            if feature is None:
                return None
            return [feature["fix_action"], feature["fix_status"], feature["fix_message"]]

        # Fix the touching issue: the roads of the issue are checked again, and the issue is deleted
        assert runner.run("fix_graph_issue", layer_id=points.id(), issue_id=touching["id"]) is None
        assert issue_values(touching["id"]) is None

        # A crossing issue has no fix action: nothing is done
        runner.run("fix_graph_issue", layer_id=points.id(), issue_id=crossings[0]["id"])
        assert issue_values(crossings[0]["id"]) == [None, None, None]

        # Select the edges of an issue
        runner.run("select_graph_issue_edges", layer_id=points.id(), issue_id=crossings[1]["id"])
        selected = sorted(f["id"] for f in edges_layer.selectedFeatures())
        assert selected == sorted(id_list(crossings[1]["edge_ids"]))

        # Choose the fix of a crossing issue: mark only its second edge as a bridge
        answers = iter([1, 2])

        def get_item(parent, title, label, items, current, editable):
            """Choose the item at the next index of the answers."""
            return items[next(answers)], True

        monkeypatch.setattr("roadnetwork.actions.graph_issues.QInputDialog.getItem", get_item)
        runner.run("choose_graph_issue_fix", layer_id=points.id(), issue_id=crossings[0]["id"])
        assert issue_values(crossings[0]["id"]) is None
        edge_ids = id_list(crossings[0]["edge_ids"])
        data = connection.executeSql(f"""
            SELECT no_intersection_cutting FROM road_graph_editing.edges
            WHERE id IN ({edge_ids[0]}, {edge_ids[1]}) ORDER BY id
        """)
        assert [row[0] for row in data] == [False, True]

        # The algorithm skips the issues without fix action
        output = processing.run(
            f"{processing_provider.id()}:fix_graph_issues",
            {"CONNECTION_NAME": "test", "INPUT": points},
            feedback=LoggerProcessingFeedBack(),
        )
        assert output is not None
        assert output["ERRORS"] == 0
    finally:
        project.removeMapLayers(
            [edges_layer.id()] + [layer.id() for layer in editing_schema_layers(project, "graph_issues")]
        )
        connection.executeSql(f"SELECT road_graph.drop_editing_session({editing_session_id})")

    # The table of the issues is emptied with the editing session
    data = connection.executeSql("SELECT count(*) FROM road_graph_editing.graph_issues")
    assert data[0][0] == 0


def test_merge_selected_edges_action():
    """The action Merge the 2 selected edges merges the selected edges of the editing session layer,
    in the transaction of the layers. An editing session is created around two consecutive edges of a road,
    then dropped at the end of the test."""
    connection = get_required_postgis_connection("test")
    project = QgsProject.instance()

    # Two consecutive edges of a road, joined by a node without any other edge
    data = connection.executeSql("""
        SELECT a.id, b.id
        FROM road_graph.edges AS a
        JOIN road_graph.edges AS b ON b.id = a.next_edge_id AND b.start_node = a.end_node
        WHERE (SELECT count(*) FROM road_graph.edges AS e WHERE a.end_node IN (e.start_node, e.end_node)) = 2
        AND ST_Length(a.geom) > 50 AND ST_Length(b.geom) > 50
        ORDER BY a.id
        LIMIT 1
    """)
    first_id, second_id = data[0]
    data = connection.executeSql(f"""
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'Merge action test', 'test', ST_Envelope(ST_Buffer(e.geom, 300))
        FROM road_graph.edges AS e
        WHERE e.id = {first_id}
        RETURNING id
    """)
    editing_session_id = data[0][0]
    connection.executeSql(f"SELECT road_graph.copy_data_to_editing_session({editing_session_id})")

    # Edges layer of the editing session, in editing mode with a transaction
    uri = QgsDataSourceUri(connection.uri())
    uri.setDataSource("road_graph_editing", "edges", "geom", "", "id")
    edges_layer = QgsVectorLayer(uri.uri(), "edges copie", "postgres")
    assert edges_layer.isValid()
    transaction_mode = project.transactionMode()
    project.setTransactionMode(Qgis.TransactionMode.AutomaticGroups)
    project.addMapLayer(edges_layer)
    try:
        assert edges_layer.startEditing()
        assert edges_layer.dataProvider().transaction() is not None

        # Only one selected edge: nothing is done
        edges_layer.selectByExpression(f'"id" = {first_id}')
        assert runner.run("merge_selected_edges", layer_id=edges_layer.id()) is None
        assert next(edges_layer.getFeatures(f'"id" = {second_id}'), None) is not None

        # The two edges are merged into the edge with the lowest id
        edges_layer.selectByExpression(f'"id" IN ({first_id}, {second_id})')
        runner.run("merge_selected_edges", layer_id=edges_layer.id())
        assert next(edges_layer.getFeatures(f'"id" = {max(first_id, second_id)}'), None) is None
        assert next(edges_layer.getFeatures(f'"id" = {min(first_id, second_id)}'), None) is not None
        assert edges_layer.selectedFeatureCount() == 0
        assert edges_layer.commitChanges()
    finally:
        if edges_layer.isEditable():
            edges_layer.rollBack()
        project.removeMapLayer(edges_layer.id())
        project.setTransactionMode(transaction_mode)
        connection.executeSql(f"SELECT road_graph.drop_editing_session({editing_session_id})")


def test_run_fix_editing_mode_without_transaction():
    """The fixes of the issues are saved at once when the layers of the editing session are in editing mode
    without transaction, unless these layers have modifications which are not saved yet.
    An editing session is created around two issues G01, then dropped at the end of the test."""
    connection = get_required_postgis_connection("test")
    project = QgsProject.instance()

    # Editing session around two touching issues G01 close to each other
    data = connection.executeSql("""
        WITH touching AS (
            SELECT i.geom
            FROM road_graph.check_graph(ARRAY['G01']) AS i
            WHERE i.details->>'crossing_type' = 'touching'
        )
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'Run fix test', 'test', ST_Envelope(ST_Buffer(a.geom, 300))
        FROM touching AS a
        WHERE (SELECT count(*) FROM touching AS b WHERE ST_DWithin(a.geom, b.geom, 250)) >= 2
        LIMIT 1
        RETURNING id
    """)
    editing_session_id = data[0][0]
    connection.executeSql(f"SELECT road_graph.copy_data_to_editing_session({editing_session_id})")

    # Edges layer of the editing session in editing mode, without transaction
    uri = QgsDataSourceUri(connection.uri())
    uri.setDataSource("road_graph_editing", "edges", "geom", "", "id")
    edges_layer = QgsVectorLayer(uri.uri(), "edges copie", "postgres")
    assert edges_layer.isValid()
    project.addMapLayer(edges_layer)
    try:
        assert edges_layer.startEditing()
        assert edges_layer.dataProvider().transaction() is None

        # Touching issues of the editing session
        data = connection.executeSql("""
            SELECT i.fix_action, i.fix_params::text
            FROM road_graph_editing.check_graph(ARRAY['G01']) AS i
            JOIN road_graph.editing_sessions AS s ON ST_Intersects(s.geom, i.geom)
            WHERE s.label = 'Run fix test' AND i.details->>'crossing_type' = 'touching'
            ORDER BY i.id
        """)
        assert len(data) >= 2

        # Without modification of the layer, the fix is saved at once
        status, message = run_fix("test", data[0][0], data[0][1], project)
        assert status == "success", message

        # With a modification which is not saved, the fix is refused, and the layer is named
        feature = next(edges_layer.getFeatures())
        index = edges_layer.fields().indexOf("id_source")
        assert edges_layer.changeAttributeValue(feature.id(), index, "modified")
        assert edges_layer.isModified()
        status, message = run_fix("test", data[1][0], data[1][1], project)
        assert status == "error"
        assert "edges copie" in message
    finally:
        edges_layer.rollBack()
        project.removeMapLayer(edges_layer.id())
        connection.executeSql(f"SELECT road_graph.drop_editing_session({editing_session_id})")


# Issues of G02 fixed by the tests: the largest gap, and gaps less than 50 cm from the middle
# of the other edge or from its start or end point. Each case is fixed differently
T_JUNCTION_GAP_CASES = {
    "largest": "TRUE ORDER BY (i.details->>'distance')::numeric DESC",
    "small_edge": (
        "(i.details->>'distance')::numeric < 0.5 AND i.details->>'join_type' = 'edge' "
        "ORDER BY (i.details->>'distance')::numeric DESC"
    ),
    "small_edge_end": (
        "(i.details->>'distance')::numeric < 0.5 AND i.details->>'join_type' = 'edge_end' "
        "ORDER BY (i.details->>'distance')::numeric DESC"
    ),
}


@pytest.mark.parametrize("case", T_JUNCTION_GAP_CASES.keys())
def test_check_graph_t_junction_gaps(rollback_db_connection: psycopg.Connection, case: str):
    """Check G02: edges ending near another edge without being connected to it.
    The issue of the given case is fixed in an editing session created around it.
    The changes are rolled back at the end of the test.

    :param case: The issue to fix, key of T_JUNCTION_GAP_CASES
    """
    cursor = rollback_db_connection.cursor()

    # Issues of the production schema: the distance is lower than the default tolerance of 2 m
    cursor.execute("""
        SELECT count(*), max((details->>'distance')::numeric)::float, bool_and(fix_action = 'extend_edge')
        FROM road_graph.check_graph(ARRAY['G02'])
    """)
    count, max_distance, all_extend = fetch_one(cursor)
    assert count > 0
    assert max_distance <= 2
    assert all_extend

    # The tolerance can be changed
    cursor.execute("""
        SELECT count(*), max((details->>'distance')::numeric)::float
        FROM road_graph.check_graph(ARRAY['G02'], NULL, '{"G02": {"tolerance": 0.5}}')
    """)
    small_count, small_max_distance = fetch_one(cursor)
    assert small_count < count
    assert small_max_distance <= 0.5

    # Editing session around the issue
    issue_filter = T_JUNCTION_GAP_CASES[case]
    cursor.execute(f"""
        WITH issue AS (
            SELECT i.geom
            FROM road_graph.check_graph(ARRAY['G02']) AS i
            WHERE {issue_filter}
            LIMIT 1
        )
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G02 test', 'test', ST_Envelope(ST_Buffer(i.geom, 100))
        FROM issue AS i
        RETURNING id
    """)
    row = cursor.fetchone()
    assert row is not None
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (row[0],))

    cursor.execute(f"""
        SELECT i.fix_params, i.details->>'join_type'
        FROM road_graph_editing.check_graph(ARRAY['G02']) AS i
        JOIN road_graph.editing_sessions AS s ON ST_Intersects(s.geom, i.geom)
        WHERE s.label = 'G02 test'
        AND {issue_filter}
        LIMIT 1
    """)
    params, join_type = fetch_one(cursor)
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges")
    edges_count = fetch_one(cursor)[0]

    def fix() -> dict:
        """Fix the issue in the editing session."""
        cursor.execute("SELECT road_graph_editing.fix_graph_issue('extend_edge', %s)", (json.dumps(params),))
        row = cursor.fetchone()
        assert row is not None
        return row[0]

    result = fix()
    assert result["status"] == "success", result

    # The free end of the edge is on the point to join, and its node is used by other edges:
    # the other edge has been split there, or the point to join is the start or end point of the other edge
    cursor.execute(
        """
        SELECT
            ST_Distance(n.geom, ST_GeomFromEWKT(%(target)s)),
            (SELECT count(*) FROM road_graph_editing.edges AS o WHERE n.id IN (o.start_node, o.end_node))
        FROM road_graph_editing.edges AS e
        JOIN road_graph_editing.nodes AS n
            ON n.id = CASE WHEN %(side)s = 'start' THEN e.start_node ELSE e.end_node END
        WHERE e.id = %(edge_id)s
        """,
        params,
    )
    distance, edges_at_node = fetch_one(cursor)
    # The coordinates of the nodes and edges are rounded to 10 cm by the triggers
    assert distance < 0.1
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges")
    if join_type == "edge":
        assert edges_at_node == 3
        assert fetch_one(cursor)[0] == edges_count + 1
    else:
        assert edges_at_node >= 2
        assert fetch_one(cursor)[0] == edges_count

    # The issue is fixed
    assert fix()["status"] == "skipped"
    cursor.execute(
        "SELECT count(*) FROM road_graph_editing.check_graph(ARRAY['G02']) WHERE fix_params->>'point' = %s",
        (params["point"],),
    )
    assert fetch_one(cursor)[0] == 0


def test_check_graph_close_nodes(rollback_db_connection: psycopg.Connection):
    """Check G03: nodes close to each other, which should be the same node.
    The issues are fixed in an editing session created around one of them.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Issues of the production schema: the distance is lower than the default tolerance of 1 m,
    # and the node to keep is the first node: the node with the most edges, or else the lowest id
    cursor.execute("""
        WITH node_edges AS (
            SELECT n.id, count(e.id) AS edge_count
            FROM road_graph.nodes AS n
            LEFT JOIN road_graph.edges AS e ON n.id IN (e.start_node, e.end_node)
            GROUP BY n.id
        )
        SELECT count(*), max((details->>'distance')::numeric)::float, bool_and(fix_action = 'merge_nodes'),
            bool_and(
                (fix_params->>'keep_node_id')::integer = node_ids[1]
                AND (
                    k.edge_count > r.edge_count
                    OR (k.edge_count = r.edge_count AND node_ids[1] < node_ids[2])
                )
            )
        FROM road_graph.check_graph(ARRAY['G03']) AS i
        JOIN node_edges AS k ON k.id = i.node_ids[1]
        JOIN node_edges AS r ON r.id = i.node_ids[2]
    """)
    count, max_distance, all_merge, keep_first = fetch_one(cursor)
    assert count > 0
    assert max_distance <= 1
    assert all_merge
    assert keep_first

    # The tolerance can be changed
    cursor.execute("""
        SELECT count(*) FROM road_graph.check_graph(ARRAY['G03'], NULL, '{"G03": {"tolerance": 0.15}}')
    """)
    assert fetch_one(cursor)[0] < count

    # Editing session around an issue
    cursor.execute("""
        WITH issue AS (
            SELECT geom FROM road_graph.check_graph(ARRAY['G03']) ORDER BY id LIMIT 1
        )
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G03 test', 'test', ST_Envelope(ST_Buffer(i.geom, 100))
        FROM issue AS i
        RETURNING id
    """)
    row = cursor.fetchone()
    assert row is not None
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (row[0],))

    cursor.execute("""
        SELECT i.fix_params, i.edge_ids
        FROM road_graph_editing.check_graph(ARRAY['G03']) AS i
        JOIN road_graph.editing_sessions AS s ON ST_Intersects(s.geom, i.geom)
        WHERE s.label = 'G03 test'
        ORDER BY i.id
        LIMIT 1
    """)
    params, edge_ids = fetch_one(cursor)

    def fix() -> dict:
        """Fix the issue in the editing session."""
        cursor.execute("SELECT road_graph_editing.fix_graph_issue('merge_nodes', %s)", (json.dumps(params),))
        row = cursor.fetchone()
        assert row is not None
        return row[0]

    result = fix()
    assert result["status"] == "success", result

    # The node has been removed, and all the edges use the node kept
    cursor.execute(
        "SELECT count(*) FROM road_graph_editing.nodes WHERE id = %s",
        (params["remove_node_id"],),
    )
    assert fetch_one(cursor)[0] == 0
    cursor.execute(
        """
        SELECT count(*)
        FROM road_graph_editing.edges AS e
        WHERE e.id = ANY(%s) AND %s IN (e.start_node, e.end_node)
        """,
        (edge_ids, params["keep_node_id"]),
    )
    assert fetch_one(cursor)[0] == len(edge_ids)

    # The issue is fixed
    assert fix()["status"] == "skipped"
    cursor.execute(
        """
        SELECT count(*) FROM road_graph_editing.check_graph(ARRAY['G03'])
        WHERE fix_params->>'remove_node_id' = %s
        """,
        (str(params["remove_node_id"]),),
    )
    assert fetch_one(cursor)[0] == 0


def test_edge_update_keeps_closest_node(rollback_db_connection: psycopg.Connection):
    """When an edge is modified, its start and end points stay on their nodes,
    even if another node with a lower id is less than 50 cm from them:
    the triggers use the closest node (see get_or_create_edge_node).
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Edges of the node with the highest id of the pairs of nodes less than 50 cm from each other
    cursor.execute("""
        CREATE TEMPORARY TABLE test_close_node_edges AS
        SELECT e.id AS edge_id, n.node_id, e.start_node = n.node_id AS is_start
        FROM road_graph.check_graph(ARRAY['G03'], NULL, '{"G03": {"tolerance": 0.45}}') AS i,
        LATERAL (SELECT greatest(i.node_ids[1], i.node_ids[2]) AS node_id) AS n
        JOIN road_graph.edges AS e
            ON n.node_id IN (e.start_node, e.end_node)
    """)
    cursor.execute("SELECT count(*) FROM test_close_node_edges")
    count = fetch_one(cursor)[0]
    assert count > 0

    # Modify only the vertices between the start and end points of these edges
    cursor.execute("""
        UPDATE road_graph.edges AS e
        SET geom = ST_Segmentize(e.geom, 1)
        FROM test_close_node_edges AS t
        WHERE e.id = t.edge_id
    """)

    # The edges still use their node, not the other node with a lower id
    cursor.execute("""
        SELECT count(*)
        FROM test_close_node_edges AS t
        JOIN road_graph.edges AS e
            ON e.id = t.edge_id
        WHERE CASE WHEN t.is_start THEN e.start_node ELSE e.end_node END = t.node_id
    """)
    assert fetch_one(cursor)[0] == count


def test_edge_reversed_geometry(rollback_db_connection: psycopg.Connection):
    """When the geometry of an edge is only reversed, the triggers swap its start and end nodes,
    calculate again its previous and next edges and the references of its road.
    Reversing it again gives back the original edges.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Edge in the middle of a road, and the edges of its road before the change
    cursor.execute("""
        SELECT e.id, e.road_code, e.start_node, e.end_node, e.previous_edge_id, e.next_edge_id
        FROM road_graph.edges AS e
        JOIN road_graph.roads AS r ON r.road_code = e.road_code
        WHERE r.road_type = 'road'
        AND e.previous_edge_id IS NOT NULL
        AND e.next_edge_id IS NOT NULL
        ORDER BY e.id
        LIMIT 1
    """)
    edge_id, road_code, start_node, end_node, previous_edge_id, next_edge_id = fetch_one(cursor)
    road_edges_sql = """
        SELECT
            e.id, e.start_node, e.end_node, e.previous_edge_id, e.next_edge_id,
            e.start_marker, e.start_abscissa, e.end_marker, e.end_abscissa,
            round(e.start_cumulative::numeric, 1)
        FROM road_graph.edges AS e
        WHERE e.road_code = %s
        ORDER BY e.id
    """
    cursor.execute(road_edges_sql, (road_code,))
    road_edges = cursor.fetchall()
    markers_sql = """
        SELECT m.id, ST_AsText(m.geom) FROM road_graph.markers AS m WHERE m.road_code = %s ORDER BY m.id
    """
    cursor.execute(markers_sql, (road_code,))
    markers = cursor.fetchall()

    # Reverse the edge: its nodes are swapped. It does not follow its previous and next edges anymore
    cursor.execute("UPDATE road_graph.edges SET geom = ST_Reverse(geom) WHERE id = %s", (edge_id,))
    cursor.execute(
        "SELECT start_node, end_node, previous_edge_id, next_edge_id FROM road_graph.edges WHERE id = %s",
        (edge_id,),
    )
    assert cursor.fetchone() == (end_node, start_node, None, None)
    cursor.execute(
        "SELECT next_edge_id FROM road_graph.edges WHERE id = %s UNION ALL "
        "SELECT previous_edge_id FROM road_graph.edges WHERE id = %s",
        (previous_edge_id, next_edge_id),
    )
    assert [row[0] for row in cursor.fetchall()] == [None, None]

    # Reverse it again: the edges and the markers of the road are back to their original values
    cursor.execute("UPDATE road_graph.edges SET geom = ST_Reverse(geom) WHERE id = %s", (edge_id,))
    cursor.execute(road_edges_sql, (road_code,))
    assert cursor.fetchall() == road_edges
    cursor.execute(markers_sql, (road_code,))
    assert cursor.fetchall() == markers


def test_check_graph_reversed_edges(rollback_db_connection: psycopg.Connection):
    """Check G05: edges in the opposite direction of their road.
    Two consecutive edges of a road are reversed in an editing session, then fixed.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # The test data does not contain reversed edges
    cursor.execute("SELECT count(*) FROM road_graph.check_graph(ARRAY['G05'])")
    assert fetch_one(cursor)[0] == 0

    # Two consecutive edges in the middle of a road, and an editing session around the road
    cursor.execute("""
        SELECT e.road_code, e.id, n.id
        FROM road_graph.edges AS e
        JOIN road_graph.edges AS n ON n.id = e.next_edge_id
        JOIN road_graph.roads AS r ON r.road_code = e.road_code
        WHERE r.road_type = 'road'
        AND e.previous_edge_id IS NOT NULL
        AND n.next_edge_id IS NOT NULL
        ORDER BY e.id
        LIMIT 1
    """)
    road_code, first_id, second_id = fetch_one(cursor)
    cursor.execute(
        """
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G05 test', 'test', ST_Envelope(ST_Buffer(ST_Collect(e.geom), 100))
        FROM road_graph.edges AS e
        WHERE e.road_code = %s
        RETURNING id
        """,
        (road_code,),
    )
    row = cursor.fetchone()
    assert row is not None
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (row[0],))
    road_edges_sql = """
        SELECT
            e.id, e.start_node, e.end_node, e.previous_edge_id, e.next_edge_id,
            e.start_marker, round(e.start_abscissa::numeric, 1),
            e.end_marker, round(e.end_abscissa::numeric, 1)
        FROM road_graph_editing.edges AS e
        WHERE e.road_code = %s
        ORDER BY e.id
    """
    cursor.execute(road_edges_sql, (road_code,))
    road_edges = cursor.fetchall()

    # Reverse the two edges: one issue is found for them
    cursor.execute(
        "UPDATE road_graph_editing.edges SET geom = ST_Reverse(geom) WHERE id = ANY(%s)",
        ([first_id, second_id],),
    )
    cursor.execute(
        """
        SELECT edge_ids, details->>'reason', fix_params
        FROM road_graph_editing.check_graph(ARRAY['G05'], %s)
        """,
        ([road_code],),
    )
    issues = cursor.fetchall()
    assert len(issues) == 1
    edge_ids, reason, params = issues[0]
    assert edge_ids == [first_id, second_id]
    assert reason == "markers"

    def fix() -> dict:
        """Fix the issue in the editing session."""
        cursor.execute(
            "SELECT road_graph_editing.fix_graph_issue('reverse_edges', %s)",
            (json.dumps(params),),
        )
        row = cursor.fetchone()
        assert row is not None
        return row[0]

    result = fix()
    assert result["status"] == "success", result

    # The edges of the road are back to their original nodes, neighbours and references
    cursor.execute(road_edges_sql, (road_code,))
    assert cursor.fetchall() == road_edges

    # The issue is fixed
    assert fix()["status"] == "skipped"
    cursor.execute("SELECT count(*) FROM road_graph_editing.check_graph(ARRAY['G05'], %s)", ([road_code],))
    assert fetch_one(cursor)[0] == 0


def test_check_graph_road_branches(rollback_db_connection: psycopg.Connection):
    """Check G07: roads with branches. A branch is added to a road, with the code of the road.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # The test data does not contain roads with branches
    cursor.execute("SELECT count(*) FROM road_graph.check_graph(ARRAY['G07'])")
    assert fetch_one(cursor)[0] == 0

    # Add a branch at the node between two edges of a road
    cursor.execute("""
        SELECT e.road_code, e.end_node, e.id, e.next_edge_id
        FROM road_graph.edges AS e
        JOIN road_graph.roads AS r ON r.road_code = e.road_code
        WHERE r.road_type = 'road'
        AND e.next_edge_id IS NOT NULL
        ORDER BY e.id
        LIMIT 1
    """)
    road_code, node_id, arriving_id, leaving_id = fetch_one(cursor)
    cursor.execute(
        """
        INSERT INTO road_graph.edges (road_code, geom)
        SELECT %s, ST_MakeLine(n.geom, ST_Translate(n.geom, 80, 120))
        FROM road_graph.nodes AS n
        WHERE n.id = %s
        RETURNING id
        """,
        (road_code, node_id),
    )
    branch_id = fetch_one(cursor)[0]

    # One issue at the node, without fix action: the branch is the new edge
    cursor.execute(
        """
        SELECT edge_ids, node_ids, details, fix_action
        FROM road_graph.check_graph(ARRAY['G07'], %s)
        """,
        ([road_code],),
    )
    issues = cursor.fetchall()
    assert len(issues) == 1
    edge_ids, node_ids, details, fix_action = issues[0]
    assert sorted(edge_ids) == sorted([arriving_id, leaving_id, branch_id])
    assert node_ids == [node_id]
    assert details["main_edge_ids"] == [arriving_id, leaving_id]
    assert details["branch_edge_ids"] == [branch_id]
    assert fix_action is None


def test_check_graph_parallel_edges(rollback_db_connection: psycopg.Connection):
    """Check G08: parallel edges of the same road. A carriageway parallel to an edge is added,
    with the code of the road. The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Issues of the production schema: the edges are parallel along at least 10 m,
    # less than 30 m from each other
    cursor.execute("""
        SELECT
            count(*),
            bool_and((details->>'parallel_length')::numeric >= 10 AND (details->>'distance')::numeric <= 30),
            bool_and(fix_action IS NULL AND severity = 'warning')
        FROM road_graph.check_graph(ARRAY['G08'])
    """)
    count, all_parallel, all_manual = fetch_one(cursor)
    assert all_parallel
    assert all_manual

    # The minimum length can be changed
    cursor.execute("""
        SELECT count(*) FROM road_graph.check_graph(ARRAY['G08'], NULL, '{"G08": {"min_length": 5000}}')
    """)
    assert fetch_one(cursor)[0] < count or count == 0

    # Add a carriageway 15 m from an edge of a road, with the code of the road
    cursor.execute("""
        SELECT e.id, e.road_code
        FROM road_graph.edges AS e
        JOIN road_graph.roads AS r ON r.road_code = e.road_code
        WHERE r.road_type = 'road'
        AND ST_Length(e.geom) > 200
        -- Almost straight edge: its offset curve is a simple line
        AND ST_Length(e.geom) < 1.01 * ST_Distance(ST_StartPoint(e.geom), ST_EndPoint(e.geom))
        ORDER BY e.id
        LIMIT 1
    """)
    edge_id, road_code = fetch_one(cursor)
    cursor.execute(
        """
        INSERT INTO road_graph.edges (road_code, geom)
        SELECT e.road_code, ST_LineSubstring(ST_OffsetCurve(e.geom, 15), 0.2, 0.8)
        FROM road_graph.edges AS e
        WHERE e.id = %s
        RETURNING id
        """,
        (edge_id,),
    )
    carriageway_id = fetch_one(cursor)[0]

    # One issue for the two edges
    cursor.execute(
        """
        SELECT details
        FROM road_graph.check_graph(ARRAY['G08'], %s)
        WHERE edge_ids = %s::integer[]
        """,
        ([road_code], [edge_id, carriageway_id]),
    )
    issues = cursor.fetchall()
    assert len(issues) == 1
    details = issues[0][0]
    assert abs(float(details["distance"]) - 15) < 0.2
    assert float(details["parallel_length"]) > 100


def test_check_graph_short_edges(rollback_db_connection: psycopg.Connection):
    """Check G09: short edges. The edges near a roundabout are ignored.
    An issue is fixed in an editing session created around it.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Issues of the production schema: the edges are shorter than 3 m.
    # The only edge of a road has no fix action
    cursor.execute("""
        SELECT
            count(*),
            bool_and((details->>'length')::numeric < 3),
            bool_and(
                (fix_action = 'collapse_edge')
                = ((SELECT count(*) FROM road_graph.edges AS e WHERE e.road_code = i.road_code) > 1)
            )
        FROM road_graph.check_graph(ARRAY['G09']) AS i
    """)
    count, all_short, all_fix_actions = fetch_one(cursor)
    assert count > 0
    assert all_short
    assert all_fix_actions

    # The minimum length can be changed
    cursor.execute("""
        SELECT count(*) FROM road_graph.check_graph(ARRAY['G09'], NULL, '{"G09": {"min_length": 2.2}}')
    """)
    assert fetch_one(cursor)[0] < count

    # A short edge arriving at a roundabout is ignored
    cursor.execute("""
        WITH ring_node AS (
            SELECT e.start_node AS node_id, a.road_code
            FROM road_graph.edges AS e
            JOIN road_graph.roads AS r ON r.road_code = e.road_code AND r.road_type = 'roundabout'
            JOIN road_graph.edges AS a
                ON e.start_node IN (a.start_node, a.end_node) AND a.road_code != e.road_code
            JOIN road_graph.roads AS ar ON ar.road_code = a.road_code AND ar.road_type = 'road'
            ORDER BY e.id
            LIMIT 1
        )
        INSERT INTO road_graph.edges (road_code, geom)
        SELECT rn.road_code, ST_MakeLine(ST_Translate(n.geom, 1.5, 1.5), n.geom)
        FROM ring_node AS rn
        JOIN road_graph.nodes AS n ON n.id = rn.node_id
        RETURNING id
    """)
    roundabout_edge_id = fetch_one(cursor)[0]
    cursor.execute(
        "SELECT count(*) FROM road_graph.check_graph(ARRAY['G09']) WHERE edge_ids = ARRAY[%s]::integer[]",
        (roundabout_edge_id,),
    )
    assert fetch_one(cursor)[0] == 0

    # Editing session around an issue with a fix action
    cursor.execute("""
        WITH issue AS (
            SELECT geom
            FROM road_graph.check_graph(ARRAY['G09'])
            WHERE fix_action IS NOT NULL
            ORDER BY id
            LIMIT 1
        )
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G09 test', 'test', ST_Envelope(ST_Buffer(i.geom, 100))
        FROM issue AS i
        RETURNING id
    """)
    row = cursor.fetchone()
    assert row is not None
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (row[0],))
    cursor.execute("""
        SELECT i.fix_params, i.road_code
        FROM road_graph_editing.check_graph(ARRAY['G09']) AS i
        JOIN road_graph.editing_sessions AS s ON ST_Intersects(s.geom, i.geom)
        WHERE s.label = 'G09 test'
        AND i.fix_action IS NOT NULL
        ORDER BY i.id
        LIMIT 1
    """)
    params, road_code = fetch_one(cursor)
    road_length_sql = "SELECT sum(ST_Length(geom)) FROM road_graph_editing.edges WHERE road_code = %s"
    cursor.execute(road_length_sql, (road_code,))
    road_length = fetch_one(cursor)[0]
    cursor.execute(
        """
        SELECT array_agg(e.id ORDER BY e.id)
        FROM road_graph_editing.edges AS e
        WHERE %s IN (e.start_node, e.end_node) AND e.id != %s
        """,
        (params["remove_node_id"], params["edge_id"]),
    )
    moved_edge_ids = fetch_one(cursor)[0]

    def fix() -> dict:
        """Fix the issue in the editing session."""
        cursor.execute(
            "SELECT road_graph_editing.fix_graph_issue('collapse_edge', %s)",
            (json.dumps(params),),
        )
        row = cursor.fetchone()
        assert row is not None
        return row[0]

    result = fix()
    assert result["status"] == "success", result

    # The geometry of the short edge has been added to the next or previous edge of the road:
    # the length of the road has not changed
    assert "geometry added" in result["message"]
    cursor.execute(road_length_sql, (road_code,))
    assert abs(fetch_one(cursor)[0] - road_length) < 0.01

    # The edge and the node to remove have been deleted, and the other edges use the node to keep
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE id = %s", (params["edge_id"],))
    assert fetch_one(cursor)[0] == 0
    cursor.execute("SELECT count(*) FROM road_graph_editing.nodes WHERE id = %s", (params["remove_node_id"],))
    assert fetch_one(cursor)[0] == 0
    cursor.execute(
        """
        SELECT count(*)
        FROM road_graph_editing.edges AS e
        WHERE e.id = ANY(%s) AND %s IN (e.start_node, e.end_node)
        """,
        (moved_edge_ids, params["keep_node_id"]),
    )
    assert fetch_one(cursor)[0] == len(moved_edge_ids)

    # The issue is fixed
    assert fix()["status"] == "skipped"


def test_check_graph_first_marker(rollback_db_connection: psycopg.Connection):
    """Check G10: first marker of a road not at the start of the road.
    The marker 0 of a road is moved after the start of the road in an editing session, then fixed.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # In the test data, the first marker of the roads is at the start of the roads
    cursor.execute("SELECT count(*) FROM road_graph.check_graph(ARRAY['G10'])")
    assert fetch_one(cursor)[0] == 0

    # Editing session around the start of a road whose first marker is the marker 0
    cursor.execute("""
        SELECT e.road_code, e.id, m.id
        FROM road_graph.edges AS e
        JOIN road_graph.roads AS r ON r.road_code = e.road_code AND r.road_type = 'road'
        JOIN road_graph.markers AS m ON m.road_code = e.road_code AND m.code = 0 AND m.abscissa = 0
        WHERE e.previous_edge_id IS NULL
        AND e.start_cumulative = 0
        AND ST_Length(e.geom) > 50
        ORDER BY e.id
        LIMIT 1
    """)
    road_code, edge_id, marker_id = fetch_one(cursor)
    cursor.execute(
        """
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G10 test', 'test', ST_Envelope(ST_Buffer(ST_StartPoint(e.geom), 100))
        FROM road_graph.edges AS e
        WHERE e.id = %s
        RETURNING id
        """,
        (edge_id,),
    )
    row = cursor.fetchone()
    assert row is not None
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (row[0],))

    # Move the marker 0.6 m after the start of the road: the start of the road has no reference anymore
    cursor.execute(
        """
        UPDATE road_graph_editing.markers AS m
        SET geom = ST_LineInterpolatePoint(e.geom, 0.6 / ST_Length(e.geom))
        FROM road_graph_editing.edges AS e
        WHERE m.id = %s AND e.id = %s
        """,
        (marker_id, edge_id),
    )
    cursor.execute(
        """
        SELECT severity, edge_ids, marker_ids, details, fix_action, fix_params
        FROM road_graph_editing.check_graph(ARRAY['G10'], %s)
        """,
        ([road_code],),
    )
    issues = cursor.fetchall()
    assert len(issues) == 1
    severity, edge_ids, marker_ids, details, fix_action, params = issues[0]
    assert severity == "error"
    assert edge_ids == [edge_id]
    assert marker_ids == [marker_id]
    assert not details["has_start_reference"]
    assert fix_action == "move_marker"

    def fix() -> dict:
        """Fix the issue in the editing session."""
        cursor.execute(
            "SELECT road_graph_editing.fix_graph_issue('move_marker', %s)",
            (json.dumps(params),),
        )
        row = cursor.fetchone()
        assert row is not None
        return row[0]

    result = fix()
    assert result["status"] == "success", result

    # The marker is at the start of the road, which has references again
    cursor.execute(
        "SELECT start_marker, start_abscissa FROM road_graph_editing.edges WHERE id = %s",
        (edge_id,),
    )
    assert cursor.fetchone() == (0, 0)
    assert fix()["status"] == "skipped"
    cursor.execute("SELECT count(*) FROM road_graph_editing.check_graph(ARRAY['G10'], %s)", ([road_code],))
    assert fetch_one(cursor)[0] == 0


def test_check_graph_markers_order(rollback_db_connection: psycopg.Connection):
    """Check G11: markers not in the order of the road. Two markers of a road are swapped.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Issues of the production schema: markers not in the order of the road, without fix action
    cursor.execute("""
        SELECT count(*), bool_and(
            details->>'issue_type' = 'order' AND fix_action IS NULL AND cardinality(marker_ids) = 1
        )
        FROM road_graph.check_graph(ARRAY['G11'])
    """)
    count, all_order = fetch_one(cursor)
    assert count > 0
    assert all_order

    # Swap two consecutive real markers of a road whose markers are in order
    cursor.execute("""
        SELECT a.road_code, a.id, b.id
        FROM road_graph.markers AS a
        JOIN road_graph.markers AS b
            ON b.road_code = a.road_code AND b.code = a.code + 1 AND b.abscissa = 0 AND NOT b.is_virtual
        JOIN road_graph.roads AS r ON r.road_code = a.road_code AND r.road_type = 'road'
        WHERE a.code > 0 AND a.abscissa = 0 AND NOT a.is_virtual
        AND NOT EXISTS (
            SELECT 1 FROM road_graph.check_graph(ARRAY['G11']) AS i WHERE i.road_code = a.road_code
        )
        ORDER BY a.road_code, a.code
        LIMIT 1
    """)
    road_code, first_id, second_id = fetch_one(cursor)
    cursor.execute(
        """
        UPDATE road_graph.markers AS m
        SET geom = o.geom
        FROM road_graph.markers AS o
        WHERE (m.id, o.id) IN ((%s, %s), (%s, %s))
        """,
        (first_id, second_id, second_id, first_id),
    )

    # One of the two markers is not in the order of the road anymore
    cursor.execute(
        "SELECT marker_ids, details->>'issue_type' FROM road_graph.check_graph(ARRAY['G11'], %s)",
        ([road_code],),
    )
    issues = cursor.fetchall()
    assert len(issues) == 1
    marker_ids, issue_type = issues[0]
    assert marker_ids[0] in (first_id, second_id)
    assert issue_type == "order"


def test_edge_old_end_node_deleted(rollback_db_connection: psycopg.Connection):
    """When the end point of an edge is moved to another node, its old end node is deleted
    if no edge uses it anymore, like its old start node.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Edge whose end node is only used by this edge, and another node 100 to 500 m from its end
    cursor.execute("""
        SELECT e.id, e.end_node, n.id
        FROM road_graph.edges AS e
        JOIN road_graph.nodes AS en ON en.id = e.end_node
        JOIN road_graph.nodes AS n
            ON ST_DWithin(n.geom, en.geom, 500) AND NOT ST_DWithin(n.geom, en.geom, 100)
        WHERE NOT EXISTS (
            SELECT 1
            FROM road_graph.edges AS o
            WHERE o.id != e.id AND e.end_node IN (o.start_node, o.end_node)
        )
        AND n.id NOT IN (e.start_node, e.end_node)
        ORDER BY e.id, n.id
        LIMIT 1
    """)
    edge_id, old_end_node, new_end_node = fetch_one(cursor)

    # Move the end point of the edge to the other node
    cursor.execute(
        """
        UPDATE road_graph.edges AS e
        SET geom = ST_SetPoint(e.geom, ST_NPoints(e.geom) - 1, n.geom)
        FROM road_graph.nodes AS n
        WHERE e.id = %s AND n.id = %s
        """,
        (edge_id, new_end_node),
    )
    cursor.execute("SELECT end_node FROM road_graph.edges WHERE id = %s", (edge_id,))
    assert fetch_one(cursor)[0] == new_end_node
    cursor.execute("SELECT count(*) FROM road_graph.nodes WHERE id = %s", (old_end_node,))
    assert fetch_one(cursor)[0] == 0


@pytest.mark.parametrize("linked", [False, True])
def test_node_moved_near_another_node(rollback_db_connection: psycopg.Connection, linked: bool):
    """When a node is moved less than 50 cm from another node, the two nodes are merged:
    the edges of the other node are attached to the moved node, and the other node is deleted.
    If the two nodes were linked by an edge, this edge is deleted.
    The changes are rolled back at the end of the test.

    :param linked: If the two nodes are linked by an edge
    """
    cursor = rollback_db_connection.cursor()

    # Two crossroads, linked by a short edge, or not linked and 100 to 300 m from each other
    cursor.execute(
        """
        WITH crossroads AS (
            SELECT n.id, n.geom
            FROM road_graph.nodes AS n
            JOIN road_graph.edges AS e ON n.id IN (e.start_node, e.end_node)
            GROUP BY n.id, n.geom
            HAVING count(e.id) >= 3
        )
        SELECT a.id, b.id, l.id
        FROM crossroads AS a
        JOIN crossroads AS b
            ON b.id != a.id AND ST_DWithin(a.geom, b.geom, 300)
        LEFT JOIN road_graph.edges AS l
            ON (l.start_node, l.end_node) IN ((a.id, b.id), (b.id, a.id))
        WHERE CASE
            WHEN %(linked)s THEN l.id IS NOT NULL AND ST_Length(l.geom) < 5
            ELSE l.id IS NULL AND ST_Distance(a.geom, b.geom) BETWEEN 100 AND 300
        END
        ORDER BY a.id, b.id
        LIMIT 1
        """,
        {"linked": linked},
    )
    node_id, other_node_id, link_id = fetch_one(cursor)
    edges_sql = """
        SELECT array_agg(e.id ORDER BY e.id)
        FROM road_graph.edges AS e
        WHERE %s IN (e.start_node, e.end_node)
    """
    cursor.execute(edges_sql, (node_id,))
    node_edges = fetch_one(cursor)[0]
    cursor.execute(edges_sql, (other_node_id,))
    other_node_edges = fetch_one(cursor)[0]

    # Move the node 30 cm from the other node
    cursor.execute(
        """
        UPDATE road_graph.nodes AS n
        SET geom = ST_Translate(o.geom, 0.3, 0)
        FROM road_graph.nodes AS o
        WHERE n.id = %s AND o.id = %s
        """,
        (node_id, other_node_id),
    )

    # The other node is deleted, and its edges use the node, except the edge linking them, deleted
    cursor.execute("SELECT count(*) FROM road_graph.nodes WHERE id = %s", (other_node_id,))
    assert fetch_one(cursor)[0] == 0
    expected_edges = sorted({*node_edges, *other_node_edges} - {link_id})
    cursor.execute(edges_sql, (node_id,))
    assert fetch_one(cursor)[0] == expected_edges
    cursor.execute(
        "SELECT count(*) FROM road_graph.edges WHERE start_node = %s AND end_node = %s",
        (node_id, node_id),
    )
    assert fetch_one(cursor)[0] == 0


# Modifications of the road D83, around its edge EDGE (20th edge of the 41 edges of the road),
# for the test of the references calculated only downstream of the modification
DOWNSTREAM_REFERENCES_EDITS = {
    "move_vertex": """
        UPDATE road_graph.edges
        SET geom = ST_SetPoint(geom, 1, ST_Translate(ST_PointN(geom, 2), 8, 8))
        WHERE id = EDGE
    """,
    "crossing_edge": """
        INSERT INTO road_graph.edges (road_code, geom)
        SELECT 'D72', ST_MakeLine(ST_Translate(p, -60, -60), ST_Translate(p, 60, 60))
        FROM (SELECT ST_LineInterpolatePoint(geom, 0.5) AS p FROM road_graph.edges WHERE id = EDGE) AS x
    """,
    "delete_edge": "DELETE FROM road_graph.edges WHERE id = EDGE",
    "move_marker": """
        UPDATE road_graph.markers AS m
        SET geom = ST_LineInterpolatePoint(e.geom, 0.5)
        FROM road_graph.edges AS e
        WHERE e.id = EDGE
        AND m.id = (
            SELECT k.id FROM road_graph.markers AS k
            WHERE k.road_code = 'D83' AND NOT k.is_virtual
            ORDER BY k.geom <-> e.geom
            LIMIT 1
        )
    """,
    "insert_marker": """
        INSERT INTO road_graph.markers (road_code, code, abscissa, is_virtual, geom)
        SELECT 'D83', e.start_marker, 999, True, ST_LineInterpolatePoint(e.geom, 0.5)
        FROM road_graph.edges AS e
        WHERE e.id = EDGE
    """,
    "delete_marker": """
        DELETE FROM road_graph.markers
        WHERE id = (
            SELECT k.id FROM road_graph.markers AS k, road_graph.edges AS e
            WHERE e.id = EDGE AND k.road_code = 'D83' AND NOT k.is_virtual
            ORDER BY k.geom <-> e.geom
            LIMIT 1
        )
    """,
}


@pytest.mark.parametrize("edit", DOWNSTREAM_REFERENCES_EDITS.keys())
def test_references_updated_downstream(rollback_db_connection: psycopg.Connection, edit: str):
    """After a modification of an edge or a marker, the triggers only calculate again the references
    of the edges downstream of the modification. The references must be the same as the ones calculated
    for all the edges of the road. The changes are rolled back at the end of the test.

    :param edit: The modification of the road, key of DOWNSTREAM_REFERENCES_EDITS
    """
    cursor = rollback_db_connection.cursor()

    # References of all the edges of the road calculated again first:
    # some references of the test data have been calculated by an older version
    cursor.execute("SELECT road_graph.update_edge_references('D83', NULL)")
    cursor.execute("""
        SELECT o.id
        FROM road_graph.get_ordered_edges('D83', -1, 'downstream') AS o
        WHERE o.edge_order = 20
    """)
    edge_id = fetch_one(cursor)[0]

    references_sql = """
        SELECT
            e.id, e.start_marker, round(e.start_abscissa::numeric, 1), round(e.start_cumulative::numeric, 1),
            e.end_marker, round(e.end_abscissa::numeric, 1), round(e.end_cumulative::numeric, 1)
        FROM road_graph.edges AS e
        WHERE e.road_code = 'D83'
        ORDER BY e.id
    """

    # Physical location of the first edge of the road: it changes if the row is updated
    first_edge_sql = """
        SELECT e.ctid::text
        FROM road_graph.get_ordered_edges('D83', -1, 'downstream') AS o
        JOIN road_graph.edges AS e ON e.id = o.id
        WHERE o.edge_order = 1
    """
    cursor.execute(first_edge_sql)
    first_edge_location = fetch_one(cursor)[0]

    # Modification: the triggers calculate the references of the edges downstream of it,
    # and do not update the first edge of the road
    cursor.execute(DOWNSTREAM_REFERENCES_EDITS[edit].replace("EDGE", str(edge_id)))
    cursor.execute(references_sql)
    references = cursor.fetchall()
    cursor.execute(first_edge_sql)
    assert fetch_one(cursor)[0] == first_edge_location

    # Same references as the ones calculated for all the edges
    cursor.execute("SELECT road_graph.update_edge_references('D83', NULL)")
    cursor.execute(references_sql)
    assert cursor.fetchall() == references


def test_road_substring_parts_order(rollback_db_connection: psycopg.Connection):
    """The parts of a line calculated from references, with an offset, follow the direction of the road:
    each part from its start to its end, and the parts one after the other.
    The order is checked with the references of the start and end points of the parts."""
    cursor = rollback_db_connection.cursor()

    # Line of the road D100 between the markers 1 and 4, 3 m on the right: it has several parts
    cursor.execute("""
        SELECT
            (p).path[1],
            road_graph.get_reference_from_point(ST_StartPoint((p).geom), 'D100'),
            road_graph.get_reference_from_point(ST_EndPoint((p).geom), 'D100')
        FROM (
            SELECT ST_Dump(ST_GeomFromGeoJSON(
                road_graph.get_road_substring_from_references('D100', 1, 0, 4, 0, 3, 'right')->>'geom'
            )) AS p
        ) AS x
        ORDER BY 1
    """)
    parts = cursor.fetchall()
    assert len(parts) > 1

    def position(reference: dict) -> float:
        """Position of a point along the road, from its references.

        :param reference: The references of the point
        :return: The marker code multiplied by 100 000, plus the abscissa
        """
        return reference["marker_code"] * 100000 + float(reference["abscissa"])

    # Each part goes in the direction of the road, and starts after the end of the previous part
    previous_end = None
    for _index, start, end in parts:
        assert position(start) <= position(end)
        if previous_end is not None:
            assert previous_end <= position(start) + 1
        previous_end = position(end)


def test_check_graph_edge_links(rollback_db_connection: psycopg.Connection):
    """Check G06: previous and next edges inconsistent with the geometry.
    In an editing session, an edge of a road is linked to the edge after its next edge,
    then the issue is fixed.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # The test data has no issue
    cursor.execute("SELECT count(*) FROM road_graph.check_graph(ARRAY['G06'])")
    assert fetch_one(cursor)[0] == 0

    # Three consecutive edges of a road, and an editing session around the road
    cursor.execute("""
        SELECT a.road_code, a.id, b.id, c.id
        FROM road_graph.edges AS a
        JOIN road_graph.edges AS b ON b.id = a.next_edge_id AND b.start_node = a.end_node
        JOIN road_graph.edges AS c ON c.id = b.next_edge_id AND c.start_node = b.end_node
        JOIN road_graph.roads AS r ON r.road_code = a.road_code AND r.road_type = 'road'
        ORDER BY a.id
        LIMIT 1
    """)
    road_code, first_id, second_id, third_id = fetch_one(cursor)
    cursor.execute(
        """
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G06 test', 'test', ST_Envelope(ST_Buffer(ST_Collect(e.geom), 100))
        FROM road_graph.edges AS e
        WHERE e.road_code = %s
        RETURNING id
        """,
        (road_code,),
    )
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (fetch_one(cursor)[0],))
    cursor.execute("SELECT road_graph_editing.update_edge_references(%s, NULL)", (road_code,))
    references_sql = """
        SELECT
            e.id, e.previous_edge_id, e.next_edge_id,
            e.start_marker, round(e.start_abscissa::numeric, 1),
            e.end_marker, round(e.end_abscissa::numeric, 1)
        FROM road_graph_editing.edges AS e
        WHERE e.road_code = %s
        ORDER BY e.id
    """
    cursor.execute(references_sql, (road_code,))
    road_edges = cursor.fetchall()

    # The first edge is linked to the third edge, without the triggers
    cursor.execute("SET LOCAL road.graph.disable.trigger = '1'")
    cursor.execute(
        "UPDATE road_graph_editing.edges SET next_edge_id = %s WHERE id = %s",
        (third_id, first_id),
    )
    cursor.execute(
        "UPDATE road_graph_editing.edges SET previous_edge_id = %s WHERE id = %s",
        (first_id, third_id),
    )
    cursor.execute("SET LOCAL road.graph.disable.trigger = '0'")

    # One issue for the road, with the expected links
    cursor.execute(
        "SELECT edge_ids, details, fix_params FROM road_graph_editing.check_graph(ARRAY['G06'], %s)",
        ([road_code],),
    )
    issues = cursor.fetchall()
    assert len(issues) == 1
    edge_ids, details, params = issues[0]
    assert edge_ids == sorted([first_id, third_id])
    expected = {link["edge_id"]: link for link in details["links"]}
    assert expected[first_id]["expected_next_edge_id"] == second_id
    assert expected[third_id]["expected_previous_edge_id"] == second_id

    def fix() -> dict:
        """Fix the issue in the editing session."""
        cursor.execute(
            "SELECT road_graph_editing.fix_graph_issue('relink_edges', %s)",
            (json.dumps(params),),
        )
        return fetch_one(cursor)[0]

    result = fix()
    assert result["status"] == "success", result

    # The links and the references of the road are back to their original values
    cursor.execute(references_sql, (road_code,))
    assert cursor.fetchall() == road_edges
    assert fix()["status"] == "skipped"

    # A branch of the road, ending at the end node of the first edge, prevents to order its edges:
    # the error of the fix gives the issue of the check G07, with its node
    cursor.execute(
        """
        INSERT INTO road_graph_editing.edges (road_code, geom)
        SELECT e.road_code, ST_MakeLine(ST_Translate(ST_EndPoint(e.geom), 10, 10), ST_EndPoint(e.geom))
        FROM road_graph_editing.edges AS e
        WHERE e.id = %s
        RETURNING id
        """,
        (first_id,),
    )
    branch_id = fetch_one(cursor)[0]
    cursor.execute("SELECT end_node FROM road_graph_editing.edges WHERE id = %s", (first_id,))
    node_id = fetch_one(cursor)[0]
    result = fix()
    assert result["status"] == "error", result
    assert f"fix first the issues G07 at the node {node_id} (edges " in result["message"]
    assert str(branch_id) in result["message"]


def test_check_graph_edge_links_across_gap(rollback_db_connection: psycopg.Connection):
    """Check G06: links across a gap of the road. In an editing session, an edge of a road is deleted
    without the triggers, which leaves a gap between the previous and next edges. The link across the gap
    is set to the first edge after the gap, when it is wrong or missing.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Four consecutive edges of a road, the second one shorter than the gap tolerance (150 m),
    # and an editing session around the road
    cursor.execute("""
        SELECT a.road_code, a.id, b.id, c.id, d.id
        FROM road_graph.edges AS a
        JOIN road_graph.edges AS b ON b.id = a.next_edge_id AND b.start_node = a.end_node
        JOIN road_graph.edges AS c ON c.id = b.next_edge_id AND c.start_node = b.end_node
        JOIN road_graph.edges AS d ON d.id = c.next_edge_id AND d.start_node = c.end_node
        JOIN road_graph.roads AS r ON r.road_code = a.road_code AND r.road_type = 'road'
        WHERE ST_Length(b.geom) < 150
        ORDER BY a.id
        LIMIT 1
    """)
    road_code, first_id, gap_id, after_id, last_id = fetch_one(cursor)
    cursor.execute(
        """
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G06 gap test', 'test', ST_Envelope(ST_Buffer(ST_Collect(e.geom), 100))
        FROM road_graph.edges AS e
        WHERE e.road_code = %s
        RETURNING id
        """,
        (road_code,),
    )
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (fetch_one(cursor)[0],))

    def set_links(next_id: Optional[int]):
        """Delete the edge of the gap if needed, and set the link across the gap, without the triggers."""
        cursor.execute("SET LOCAL road.graph.disable.trigger = '1'")
        cursor.execute("DELETE FROM road_graph_editing.edges WHERE id = %s", (gap_id,))
        links_sql = "UPDATE road_graph_editing.edges SET {} = %s WHERE id = %s"
        cursor.execute(links_sql.format("next_edge_id"), (next_id, first_id))
        cursor.execute(links_sql.format("previous_edge_id"), (None, after_id))
        cursor.execute("SET LOCAL road.graph.disable.trigger = '0'")

    def expected_links(options: Optional[str] = None) -> dict:
        """Expected next and previous edges of the edges of the issue of the road, by edge id."""
        cursor.execute(
            "SELECT details FROM road_graph_editing.check_graph(ARRAY['G06'], %s, %s)",
            ([road_code], options),
        )
        rows = cursor.fetchall()
        if not rows:
            return {}
        return {
            link["edge_id"]: (link["expected_previous_edge_id"], link["expected_next_edge_id"])
            for link in rows[0][0]["links"]
        }

    def fix_and_check():
        """Fix the issue, then check the links across the gap and the references after it."""
        cursor.execute(
            "SELECT road_graph_editing.fix_graph_issue('relink_edges', %s)",
            (json.dumps({"road_code": road_code}),),
        )
        result = fetch_one(cursor)[0]
        assert result["status"] == "success", result
        cursor.execute(
            "SELECT next_edge_id FROM road_graph_editing.edges WHERE id = %s",
            (first_id,),
        )
        assert fetch_one(cursor)[0] == after_id
        cursor.execute(
            "SELECT previous_edge_id, start_marker FROM road_graph_editing.edges WHERE id = %s",
            (after_id,),
        )
        previous_id, start_marker = fetch_one(cursor)
        assert previous_id == first_id
        assert start_marker is not None

    # Wrong link across the gap, to the edge after the first edge of the piece: set to this first edge
    set_links(last_id)
    links = expected_links()
    assert links[first_id][1] == after_id
    assert links[after_id][0] == first_id
    fix_and_check()

    # Missing link across the gap: set to the piece starting near the end of the edge
    set_links(None)
    links = expected_links()
    assert links[first_id][1] == after_id
    assert links[after_id][0] == first_id
    # Farther than the tolerance, the missing link is not an issue
    assert first_id not in expected_links('{"G06": {"gap_tolerance": 0.001}}')
    fix_and_check()


def test_merge_two_edges_keeping_node(rollback_db_connection: psycopg.Connection):
    """Two edges of a road are merged, the node between them being kept for another road starting there,
    marked as not to be cut at the intersections, like a road starting on a bridge above the merged road.
    Moving the end of this other road along the merged edge does not split it anymore.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # T junction: two consecutive edges of a road, and an edge of another road at their node
    cursor.execute("""
        SELECT n.id, a.road_code, a.id, b.id, c.road_code, c.id
        FROM road_graph.nodes AS n
        JOIN road_graph.edges AS a ON a.end_node = n.id
        JOIN road_graph.edges AS b
            ON b.start_node = n.id AND b.road_code = a.road_code AND a.next_edge_id = b.id
        JOIN road_graph.edges AS c ON n.id IN (c.start_node, c.end_node) AND c.road_code != a.road_code
        JOIN road_graph.roads AS r ON r.road_code = c.road_code AND r.road_type = 'road'
        WHERE (SELECT count(*) FROM road_graph.edges AS e WHERE n.id IN (e.start_node, e.end_node)) = 3
        AND ST_Length(a.geom) > 50 AND ST_Length(b.geom) > 50 AND ST_Length(c.geom) > 50
        ORDER BY n.id
        LIMIT 1
    """)
    node_id, road_code, first_id, second_id, other_road_code, other_id = fetch_one(cursor)
    cursor.execute(
        """
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'Merge test', 'test', ST_Envelope(ST_Buffer(n.geom, 500))
        FROM road_graph.nodes AS n
        WHERE n.id = %s
        RETURNING id
        """,
        (node_id,),
    )
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (fetch_one(cursor)[0],))
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE road_code = %s", (road_code,))
    edge_count = fetch_one(cursor)[0]

    # Two different edges of the same road must be given
    merge_sql = "SELECT road_graph_editing.merge_two_edges(%s, %s)"
    with (
        pytest.raises(psycopg.errors.RaiseException, match="do not have the same road"),
        rollback_db_connection.transaction(),
    ):
        cursor.execute(merge_sql, (first_id, other_id))
    with (
        pytest.raises(psycopg.errors.RaiseException, match="Two different existing edges"),
        rollback_db_connection.transaction(),
    ):
        cursor.execute(merge_sql, (first_id, first_id))

    # The other road is marked as not to be cut, then the two edges are merged: the node is kept
    cursor.execute(
        "UPDATE road_graph_editing.edges SET no_intersection_cutting = True WHERE id = %s",
        (other_id,),
    )
    cursor.execute(merge_sql, (first_id, second_id))
    assert f"The node {node_id} is kept" in fetch_one(cursor)[0]
    kept_id = min(first_id, second_id)
    cursor.execute(
        "SELECT id, no_intersection_cutting FROM road_graph_editing.edges WHERE id IN (%s, %s)",
        (first_id, second_id),
    )
    assert cursor.fetchall() == [(kept_id, True)]
    cursor.execute(
        "SELECT %s IN (start_node, end_node) FROM road_graph_editing.edges WHERE id = %s",
        (node_id, other_id),
    )
    assert fetch_one(cursor)[0] is True

    # No issue of the checks at the node for the two roads
    cursor.execute(
        """
        SELECT check_code FROM road_graph_editing.check_graph(NULL, %s) AS i
        WHERE ST_DWithin(i.geom, (SELECT geom FROM road_graph_editing.nodes WHERE id = %s), 1)
        """,
        ([road_code, other_road_code], node_id),
    )
    assert cursor.fetchall() == []

    # Moving the end of the other road 10 m along the merged edge does not split it:
    # both edges must not be cut at the intersections
    cursor.execute(
        """
        SELECT ST_LineInterpolatePoint(
            k.geom, ST_LineLocatePoint(k.geom, n.geom) + 10 / ST_Length(k.geom)
        )
        FROM road_graph_editing.edges AS k, road_graph_editing.nodes AS n
        WHERE k.id = %s AND n.id = %s
        """,
        (kept_id, node_id),
    )
    point = fetch_one(cursor)[0]
    cursor.execute(
        """
        UPDATE road_graph_editing.edges AS e
        SET geom = CASE
            WHEN e.start_node = %(node)s THEN ST_SetPoint(e.geom, 0, %(point)s::geometry)
            ELSE ST_SetPoint(e.geom, ST_NPoints(e.geom) - 1, %(point)s::geometry)
        END
        WHERE e.id = %(other)s
        """,
        {"node": node_id, "point": point, "other": other_id},
    )
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE road_code = %s", (road_code,))
    assert fetch_one(cursor)[0] == edge_count - 1


def test_check_graph_useless_nodes(rollback_db_connection: psycopg.Connection):
    """Check G04: useless nodes, without edge or between two edges of the same road.
    The issues are fixed in an editing session created around one of them.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Issues of the production schema: nodes between two edges of the same road, with the action delete_node
    cursor.execute("""
        SELECT count(*), bool_and(fix_action = 'delete_node'), bool_and(severity = 'warning'),
            bool_and(details->>'node_type' = 'two_edges' AND cardinality(edge_ids) = 2)
        FROM road_graph.check_graph(ARRAY['G04'])
    """)
    count, all_delete, all_warning, all_two_edges = fetch_one(cursor)
    assert count > 0
    assert all_delete
    assert all_warning
    assert all_two_edges

    # A node without edge is found only when all the roads are checked
    cursor.execute("""
        INSERT INTO road_graph.nodes (geom)
        SELECT ST_Translate(ST_Centroid(ST_Extent(geom)), 0, 50000) FROM road_graph.edges
        RETURNING id
    """)
    row = cursor.fetchone()
    assert row is not None
    orphan_id = row[0]
    cursor.execute(
        """
        SELECT details->>'node_type', road_code FROM road_graph.check_graph(ARRAY['G04'])
        WHERE node_ids = ARRAY[%s]::integer[]
        """,
        (orphan_id,),
    )
    assert cursor.fetchall() == [("no_edge", None)]
    cursor.execute(
        """
        SELECT count(*) FROM road_graph.check_graph(ARRAY['G04'], ARRAY['D163'])
        WHERE node_ids = ARRAY[%s]::integer[]
        """,
        (orphan_id,),
    )
    assert fetch_one(cursor)[0] == 0

    # Editing session around an issue whose edges have no issue of the previous checks:
    # the edges crossing other edges cannot be merged before fixing the issues of G01
    cursor.execute("""
        WITH issue AS (
            SELECT i.geom
            FROM road_graph.check_graph(ARRAY['G04']) AS i
            WHERE i.road_code IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                FROM road_graph.check_graph(ARRAY['G01', 'G02', 'G03']) AS o
                WHERE o.edge_ids && i.edge_ids
            )
            ORDER BY i.id
            LIMIT 1
        )
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G04 test', 'test', ST_Envelope(ST_Buffer(i.geom, 100))
        FROM issue AS i
        RETURNING id
    """)
    row = cursor.fetchone()
    assert row is not None
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (row[0],))

    # Issue of the editing session, with the start node of its first edge and the end node of its second edge
    cursor.execute("""
        SELECT i.fix_params, i.edge_ids, a.start_node, b.end_node, ST_Length(a.geom) + ST_Length(b.geom)
        FROM road_graph_editing.check_graph(ARRAY['G04']) AS i
        JOIN road_graph.editing_sessions AS s ON ST_Intersects(s.geom, i.geom)
        JOIN road_graph_editing.edges AS a ON a.id = ANY(i.edge_ids) AND a.end_node = i.node_ids[1]
        JOIN road_graph_editing.edges AS b ON b.id = ANY(i.edge_ids) AND b.start_node = i.node_ids[1]
        WHERE s.label = 'G04 test'
        ORDER BY i.id
        LIMIT 1
    """)
    params, edge_ids, start_node, end_node, length = fetch_one(cursor)

    def fix() -> dict:
        """Fix the issue in the editing session."""
        cursor.execute("SELECT road_graph_editing.fix_graph_issue('delete_node', %s)", (json.dumps(params),))
        row = cursor.fetchone()
        assert row is not None
        return row[0]

    result = fix()
    assert result["status"] == "success", result

    # The node has been deleted, and the edges merged into the edge with the lowest id,
    # from the start node of the first edge to the end node of the second edge
    cursor.execute("SELECT count(*) FROM road_graph_editing.nodes WHERE id = %s", (params["node_id"],))
    assert fetch_one(cursor)[0] == 0
    cursor.execute(
        "SELECT id, start_node, end_node, ST_Length(geom) FROM road_graph_editing.edges WHERE id = ANY(%s)",
        (edge_ids,),
    )
    rows = cursor.fetchall()
    assert len(rows) == 1
    assert rows[0][0] == min(edge_ids)
    assert rows[0][1:3] == (start_node, end_node)
    assert abs(rows[0][3] - length) < 0.01

    # The issue is fixed
    assert fix()["status"] == "skipped"
    cursor.execute(
        """
        SELECT count(*) FROM road_graph_editing.check_graph(ARRAY['G04'])
        WHERE node_ids = ARRAY[%s]::integer[]
        """,
        (params["node_id"],),
    )
    assert fetch_one(cursor)[0] == 0


def test_check_graph_duplicate_edges(rollback_db_connection: psycopg.Connection):
    """Check G12: duplicate edges. In an editing session, an edge of a road is copied
    in the chain of the road, and another edge is copied with another road code.
    The first issue is fixed, the second one has no fix action.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # The test data has no issue
    cursor.execute("SELECT count(*) FROM road_graph.check_graph(ARRAY['G12'])")
    assert fetch_one(cursor)[0] == 0

    # Three consecutive edges of a road, and an editing session around the road
    cursor.execute("""
        SELECT a.road_code, a.id, b.id, c.id
        FROM road_graph.edges AS a
        JOIN road_graph.edges AS b ON b.id = a.next_edge_id AND b.start_node = a.end_node
        JOIN road_graph.edges AS c ON c.id = b.next_edge_id AND c.start_node = b.end_node
        JOIN road_graph.roads AS r ON r.road_code = a.road_code AND r.road_type = 'road'
        ORDER BY a.id
        LIMIT 1
    """)
    road_code, first_id, second_id, third_id = fetch_one(cursor)
    cursor.execute(
        """
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G12 test', 'test', ST_Envelope(ST_Buffer(ST_Collect(e.geom), 100))
        FROM road_graph.edges AS e
        WHERE e.road_code = %s
        RETURNING id
        """,
        (road_code,),
    )
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (fetch_one(cursor)[0],))
    cursor.execute(
        "SELECT road_code FROM road_graph_editing.roads WHERE road_code != %s LIMIT 1",
        (road_code,),
    )
    other_road_code = fetch_one(cursor)[0]

    # Copies of the second edge, between the first and second edges in the chain of the road,
    # and of the third edge, with another road code, without the triggers
    cursor.execute("SET LOCAL road.graph.disable.trigger = '1'")
    cursor.execute(
        """
        INSERT INTO road_graph_editing.edges (
            road_code, start_node, end_node, previous_edge_id, next_edge_id, geom
        )
        SELECT road_code, start_node, end_node, %s, id, geom
        FROM road_graph_editing.edges
        WHERE id = %s
        RETURNING id
        """,
        (first_id, second_id),
    )
    copy_id = fetch_one(cursor)[0]
    links_sql = "UPDATE road_graph_editing.edges SET {} = %s WHERE id = %s"
    cursor.execute(links_sql.format("next_edge_id"), (copy_id, first_id))
    cursor.execute(links_sql.format("previous_edge_id"), (copy_id, second_id))
    cursor.execute(
        """
        INSERT INTO road_graph_editing.edges (road_code, start_node, end_node, geom)
        SELECT %s, end_node, start_node, ST_Reverse(geom)
        FROM road_graph_editing.edges
        WHERE id = %s
        RETURNING id
        """,
        (other_road_code, third_id),
    )
    other_copy_id = fetch_one(cursor)[0]
    cursor.execute("SET LOCAL road.graph.disable.trigger = '0'")

    # Two issues: the copy of the same road can be deleted, the copy of another road must be checked manually
    cursor.execute(
        """
        SELECT road_code, edge_ids, fix_action, fix_params
        FROM road_graph_editing.check_graph(ARRAY['G12'], %s)
        ORDER BY edge_ids
        """,
        ([road_code],),
    )
    issues = {row[1][0]: row for row in cursor.fetchall()}
    assert sorted(issues.keys()) == sorted([second_id, third_id])
    assert issues[second_id][0:3] == (road_code, [second_id, copy_id], "delete_duplicate_edges")
    assert issues[third_id][0:3] == (None, [third_id, other_copy_id], None)

    def fix() -> dict:
        """Fix the issue of the copy of the same road in the editing session."""
        cursor.execute(
            "SELECT road_graph_editing.fix_graph_issue('delete_duplicate_edges', %s)",
            (json.dumps(issues[second_id][3]),),
        )
        return fetch_one(cursor)[0]

    # The copy is deleted, and the first and second edges are linked again
    result = fix()
    assert result["status"] == "success", result
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE id = %s", (copy_id,))
    assert fetch_one(cursor)[0] == 0
    cursor.execute(
        "SELECT next_edge_id FROM road_graph_editing.edges WHERE id = %s",
        (first_id,),
    )
    assert fetch_one(cursor)[0] == second_id
    cursor.execute(
        "SELECT previous_edge_id FROM road_graph_editing.edges WHERE id = %s",
        (second_id,),
    )
    assert fetch_one(cursor)[0] == first_id
    cursor.execute("SELECT count(*) FROM road_graph_editing.check_graph(ARRAY['G06'], %s)", ([road_code],))
    assert fetch_one(cursor)[0] == 0
    assert fix()["status"] == "skipped"


def test_check_graph_useless_nodes_crossing_edges(rollback_db_connection: psycopg.Connection):
    """Check G04: the useless node of two edges crossing other edges cannot be deleted
    before fixing the issues of the check G01: the triggers would split the merged edge at the crossings.
    The error cancels the changes of the fix. The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # Issue whose edges cross other edges, and editing session around it
    cursor.execute("""
        SELECT i.fix_params, i.edge_ids
        FROM road_graph.check_graph(ARRAY['G04']) AS i
        WHERE EXISTS (
            SELECT 1
            FROM road_graph.check_graph(ARRAY['G01']) AS o
            WHERE o.edge_ids && i.edge_ids
        )
        ORDER BY i.id
        LIMIT 1
    """)
    params, edge_ids = fetch_one(cursor)
    cursor.execute(
        """
        INSERT INTO road_graph.editing_sessions (label, author, geom)
        SELECT 'G04 error test', 'test', ST_Envelope(ST_Buffer(n.geom, 100))
        FROM road_graph.nodes AS n
        WHERE n.id = %s
        RETURNING id
        """,
        (params["node_id"],),
    )
    row = cursor.fetchone()
    assert row is not None
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (row[0],))
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges")
    edge_count = fetch_one(cursor)[0]

    # The fix returns an error, and the node and the edges are unchanged
    cursor.execute("SELECT road_graph_editing.fix_graph_issue('delete_node', %s)", (json.dumps(params),))
    result = fetch_one(cursor)[0]
    assert result["status"] == "error", result
    assert "G01" in result["message"]
    cursor.execute("SELECT count(*) FROM road_graph_editing.nodes WHERE id = %s", (params["node_id"],))
    assert fetch_one(cursor)[0] == 1
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges WHERE id = ANY(%s)", (edge_ids,))
    assert fetch_one(cursor)[0] == 2
    cursor.execute("SELECT count(*) FROM road_graph_editing.edges")
    assert fetch_one(cursor)[0] == edge_count


# Roads ending on themselves, far from the test data. Lasso: tail A -> N (100 m),
# loop N -> X (200 m) then X -> N (200 m). Closed ring: A -> B (200 m), B -> C (200 m), C -> A (283 m)
LOOP_TAIL = "LINESTRING(300000 6700000, 300100 6700000)"
LOOP_FIRST = "LINESTRING(300100 6700000, 300200 6700000, 300200 6700100)"
LOOP_LAST = "LINESTRING(300200 6700100, 300100 6700100, 300100 6700000)"
RING_EDGES = (
    "LINESTRING(301000 6700000, 301200 6700000)",
    "LINESTRING(301200 6700000, 301200 6700200)",
    "LINESTRING(301200 6700200, 301000 6700000)",
)


def create_test_road(cursor: psycopg.Cursor, road_code: str, geometries: list[str]) -> list[int]:
    """Create a road and insert its edges in the given order, with the triggers.

    :param cursor: The database cursor
    :param road_code: The code of the new road
    :param geometries: The WKT geometries of the edges, in the order of insertion
    :return: The ids of the inserted edges, in the order of insertion
    """
    cursor.execute(
        """
        INSERT INTO road_graph.roads (road_code, road_type, road_class)
        SELECT %s, 'road', r.road_class
        FROM road_graph.roads AS r
        WHERE r.road_type = 'road'
        LIMIT 1
        """,
        (road_code,),
    )
    edge_ids = []
    for wkt in geometries:
        cursor.execute(
            """
            INSERT INTO road_graph.edges (road_code, geom)
            VALUES (%s, ST_GeomFromText(%s, 2154))
            RETURNING id
            """,
            (road_code, wkt),
        )
        edge_ids.append(fetch_one(cursor)[0])
    return edge_ids


def get_test_road_edges(cursor: psycopg.Cursor, edge_ids: list[int]) -> list[tuple]:
    """Get the links and the references of the given edges, in the given order.

    :param cursor: The database cursor
    :param edge_ids: The ids of the edges
    :return: For each edge: previous and next edges, start and end abscissa, end cumulative
    """
    cursor.execute(
        """
        SELECT e.previous_edge_id, e.next_edge_id, e.start_abscissa, e.end_abscissa, e.end_cumulative
        FROM unnest(%s::integer[]) WITH ORDINALITY AS x(id, ord)
        JOIN road_graph.edges AS e ON e.id = x.id
        ORDER BY x.ord
        """,
        (edge_ids,),
    )
    return cursor.fetchall()


def get_test_road_issues(cursor: psycopg.Cursor, road_code: str) -> list[tuple]:
    """Get the issues of the checks of the given road, except the useless nodes (G04).

    :param cursor: The database cursor
    :param road_code: The road code
    :return: The check codes and edges of the issues
    """
    cursor.execute(
        "SELECT check_code, edge_ids FROM road_graph.check_graph(NULL, %s) WHERE check_code != 'G04'",
        ([road_code],),
    )
    return cursor.fetchall()


@pytest.mark.parametrize("loop_order", ["first_then_last", "last_then_first"])
def test_road_ending_on_itself(rollback_db_connection: psycopg.Connection, loop_order: str):
    """A road ends on itself (lasso), without a BIS road: the last edge of the loop has no next edge,
    the references follow the road until its end, and the checks find no issue.
    The edges of the loop are created in both orders. The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    loop = [LOOP_FIRST, LOOP_LAST] if loop_order == "first_then_last" else [LOOP_LAST, LOOP_FIRST]
    ids = create_test_road(cursor, "TEST_LOOP", [LOOP_TAIL, *loop])
    tail_id = ids[0]
    first_id, last_id = (ids[1], ids[2]) if loop_order == "first_then_last" else (ids[2], ids[1])

    # Links without cycle, and references until the end of the road (500 m)
    assert get_test_road_edges(cursor, [tail_id, first_id, last_id]) == [
        (None, first_id, 0, 100, 100),
        (tail_id, last_id, 100, 300, 300),
        (first_id, None, 300, 500, 500),
    ]
    cursor.execute("SELECT array_agg(id ORDER BY edge_order) FROM road_graph.get_ordered_edges('TEST_LOOP')")
    assert fetch_one(cursor)[0] == [tail_id, first_id, last_id]

    # No inconsistent links (G06) nor branch (G07) at the node where the road ends on itself
    assert get_test_road_issues(cursor, "TEST_LOOP") == []

    # A point on this node gets the references of the first passage of the road
    cursor.execute(
        "SELECT road_graph.get_reference_from_point('SRID=2154;POINT(300100 6700000)', 'TEST_LOOP')"
    )
    assert fetch_one(cursor)[0]["abscissa"] == 100

    # References to geometry, after the node
    cursor.execute("""
        SELECT
            ST_AsText(
                (road_graph.get_road_point_from_reference('TEST_LOOP', 0, 450, 0, 'right')->>'geom')::geometry
            ),
            round(ST_Length(
                (
                    road_graph.get_road_substring_from_references('TEST_LOOP', 0, 50, 0, 480, 0, 'right')
                    ->>'geom'
                )::geometry
            )::numeric, 2)
    """)
    assert fetch_one(cursor) == ("POINT(300100 6700050)", 430)

    # The lines ending on the node follow the road: the end of a line on the loop is its end (0+500),
    # and the end of a line on the tail is the node (0+100)
    cursor.execute("""
        SELECT
            road_graph.get_line_extremity_reference(l.geom, 'TEST_LOOP', 'start')->>'abscissa',
            road_graph.get_line_extremity_reference(l.geom, 'TEST_LOOP', 'end')->>'abscissa'
        FROM unnest(ARRAY[
            'SRID=2154;LINESTRING(
                300150 6700000, 300200 6700000, 300200 6700100, 300100 6700100, 300100 6700000
            )',
            'SRID=2154;LINESTRING(300050 6700000, 300100 6700000)',
            'SRID=2154;LINESTRING(
                300100 6700000, 300100 6700100, 300200 6700100, 300200 6700000, 300100 6700000
            )'
        ]::geometry[]) WITH ORDINALITY AS l(geom, ord)
        ORDER BY l.ord
    """)
    assert cursor.fetchall() == [("150.00", "500.00"), ("50.00", "100.00"), ("500.00", "100.00")]


def test_road_ending_on_itself_in_the_middle_of_an_edge(rollback_db_connection: psycopg.Connection):
    """A road ends on itself in the middle of one of its edges: the edge is cut at the new node,
    and the last edge has no next edge. The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    # The tail and the first edge of the loop are a single edge, cut by the end of the last edge
    ids = create_test_road(
        cursor,
        "TEST_LOOP",
        ["LINESTRING(300000 6700000, 300200 6700000, 300200 6700100)", LOOP_LAST],
    )
    cursor.execute(
        """
        SELECT e.id, e.previous_edge_id, e.next_edge_id, e.start_abscissa, e.end_abscissa
        FROM road_graph.edges AS e
        WHERE e.road_code = 'TEST_LOOP'
        ORDER BY e.start_cumulative
        """
    )
    rows = cursor.fetchall()
    assert len(rows) == 3
    tail, first, last = rows
    assert last[0] == ids[1]
    assert tail[1:] == (None, first[0], 0, 100)
    assert first[1:] == (tail[0], last[0], 100, 300)
    assert last[1:] == (first[0], None, 300, 500)
    assert get_test_road_issues(cursor, "TEST_LOOP") == []


def test_road_starting_on_itself(rollback_db_connection: psycopg.Connection):
    """A road starts with a loop, then continues: the first edge of the loop has no previous edge,
    and the last edge of the loop is followed by the rest of the road.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    first_id, last_id, next_id = create_test_road(
        cursor,
        "TEST_LOOP",
        [LOOP_FIRST, LOOP_LAST, "LINESTRING(300100 6700000, 300000 6700000)"],
    )
    assert get_test_road_edges(cursor, [first_id, last_id, next_id]) == [
        (None, last_id, 0, 200, 200),
        (first_id, next_id, 200, 400, 400),
        (last_id, None, 400, 500, 500),
    ]
    assert get_test_road_issues(cursor, "TEST_LOOP") == []


@pytest.mark.parametrize("insertion_order", [(0, 1, 2), (0, 2, 1)])
def test_closed_ring_road(rollback_db_connection: psycopg.Connection, insertion_order: tuple):
    """A road ends on its start (closed ring), without a BIS road: the ring starts at the marker 0,
    created at the start of the first edge, and its last edge has no next edge.
    The edges are created in two orders. The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    inserted_ids = create_test_road(cursor, "TEST_RING", [RING_EDGES[i] for i in insertion_order])
    ids = [inserted_ids[insertion_order.index(i)] for i in range(3)]
    assert get_test_road_edges(cursor, ids) == [
        (None, ids[1], 0, 200, 200),
        (ids[0], ids[2], 200, 400, 400),
        (ids[1], None, 400, 682.84, 682.84),
    ]
    assert get_test_road_issues(cursor, "TEST_RING") == []

    # The node where the ring starts is not useless
    cursor.execute(
        """
        SELECT count(*)
        FROM road_graph.check_graph(ARRAY['G04'], ARRAY['TEST_RING'])
        WHERE edge_ids @> %s::integer[]
        """,
        ([ids[0], ids[2]],),
    )
    assert fetch_one(cursor)[0] == 0

    # Updating the last edge keeps the ring open at its start
    cursor.execute("UPDATE road_graph.edges SET no_intersection_cutting = False WHERE id = %s", (ids[2],))
    assert get_test_road_edges(cursor, ids)[2] == (ids[1], None, 400, 682.84, 682.84)


def test_relink_road_ending_on_itself(rollback_db_connection: psycopg.Connection):
    """The links of a road ending on itself, made before the version 0.10 (the last edge followed by the first
    edge of the loop), are fixed by the action relink_edges of the check G06.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    tail_id, first_id, last_id = create_test_road(cursor, "TEST_LOOP", [LOOP_TAIL, LOOP_FIRST, LOOP_LAST])
    cursor.execute("SET LOCAL road.graph.disable.trigger = '1'")
    cursor.execute("UPDATE road_graph.edges SET next_edge_id = %s WHERE id = %s", (first_id, last_id))
    cursor.execute("UPDATE road_graph.edges SET previous_edge_id = %s WHERE id = %s", (last_id, first_id))
    cursor.execute("SET LOCAL road.graph.disable.trigger = '0'")

    cursor.execute(
        "SELECT check_code, edge_ids FROM road_graph.check_graph(ARRAY['G06'], ARRAY['TEST_LOOP'])"
    )
    assert cursor.fetchall() == [("G06", [first_id, last_id])]
    cursor.execute(
        "SELECT road_graph.fix_graph_relink_edges(%s)",
        (json.dumps({"road_code": "TEST_LOOP"}),),
    )
    assert fetch_one(cursor)[0]["status"] == "success"
    assert get_test_road_edges(cursor, [tail_id, first_id, last_id]) == [
        (None, first_id, 0, 100, 100),
        (tail_id, last_id, 100, 300, 300),
        (first_id, None, 300, 500, 500),
    ]


def create_test_editing_session(cursor: psycopg.Cursor, wkt: str) -> int:
    """Create an editing session around a point, and copy the production data into the editing schema.

    :param cursor: The database cursor
    :param wkt: The WKT geometry of the point: the polygon is a circle of 100 m around it
    :return: The id of the editing session
    """
    cursor.execute(
        """
        INSERT INTO road_graph.editing_sessions (label, author, unique_code, geom)
        VALUES ('Merge', 'test', 'test_merge', ST_Buffer(ST_GeomFromText(%s, 2154), 100))
        RETURNING id
        """,
        (wkt,),
    )
    session_id = fetch_one(cursor)[0]
    cursor.execute("SELECT road_graph.copy_data_to_editing_session(%s)", (session_id,))
    return session_id


def create_test_node(cursor: psycopg.Cursor, wkt: str) -> int:
    """Create a node without edge in the production schema.

    :param cursor: The database cursor
    :param wkt: The WKT geometry of the node
    :return: The id of the node
    """
    cursor.execute(
        "INSERT INTO road_graph.nodes (geom) VALUES (ST_GeomFromText(%s, 2154)) RETURNING id",
        (wkt,),
    )
    return fetch_one(cursor)[0]


@pytest.mark.parametrize("logged", [False, True])
def test_merge_keeps_nodes_used_by_other_roads(rollback_db_connection: psycopg.Connection, logged: bool):
    """Delete edges whose end node, outside the editing session polygon, is also used by a road
    which has not been copied: the node is kept, and the session can be merged.
    The changes are rolled back at the end of the test.

    :param logged: If the deletion of the node has already been logged in the editing session,
        as it was done before the version 0.10
    """
    cursor = rollback_db_connection.cursor()

    # The roads MAIN and SIDE start in the polygon and share the node (1000, 0) with the road OTHER
    main_ids = create_test_road(
        cursor, "TEST_MAIN", ["LINESTRING(0 0, 1000 0)", "LINESTRING(1000 0, 2000 0)"]
    )
    (side_id,) = create_test_road(cursor, "TEST_SIDE", ["LINESTRING(0 50, 1000 0)"])
    other_ids = create_test_road(
        cursor, "TEST_OTHER", ["LINESTRING(1000 -500, 1000 0)", "LINESTRING(1000 0, 1000 500)"]
    )
    cursor.execute("SELECT end_node FROM road_graph.edges WHERE id = %s", (main_ids[0],))
    node_id = fetch_one(cursor)[0]
    session_id = create_test_editing_session(cursor, "POINT(0 0)")
    cursor.execute("SELECT array_agg(road_code ORDER BY road_code) FROM road_graph_editing.roads")
    assert fetch_one(cursor)[0] == ["TEST_MAIN", "TEST_SIDE"]

    # The two edges of the road MAIN are not merged when the road SIDE is deleted
    cursor.execute("DELETE FROM road_graph_editing.edges WHERE id = %s", (side_id,))
    cursor.execute("SELECT array_agg(id ORDER BY id) FROM road_graph_editing.edges")
    assert fetch_one(cursor)[0] == main_ids

    # The node cannot be deleted by the user
    cursor.execute("SAVEPOINT before_error")
    with pytest.raises(psycopg.errors.RaiseException, match="used by roads outside"):
        cursor.execute("DELETE FROM road_graph_editing.nodes WHERE id = %s", (node_id,))
    cursor.execute("ROLLBACK TO SAVEPOINT before_error")

    # The node is kept when its last edges are deleted
    cursor.execute("DELETE FROM road_graph_editing.edges WHERE id = ANY(%s)", (main_ids,))
    cursor.execute("SELECT array_agg(id) FROM road_graph_editing.nodes")
    assert fetch_one(cursor)[0] == [node_id]
    if logged:
        cursor.execute(
            """
            UPDATE road_graph.editing_sessions
            SET logged_ids = jsonb_set(logged_ids, ARRAY['nodes', %s], '"D"')
            WHERE id = %s
            """,
            (str(node_id), session_id),
        )

    # Merge: only the node used by the other road remains
    cursor.execute("SELECT road_graph.merge_editing_session_data(%s)", (session_id,))
    cursor.execute(
        "SELECT count(*) FROM road_graph.edges WHERE id = ANY(%s)",
        ([*main_ids, side_id],),
    )
    assert fetch_one(cursor)[0] == 0
    cursor.execute("SELECT end_node FROM road_graph.edges WHERE id = %s", (other_ids[0],))
    assert fetch_one(cursor)[0] == node_id
    cursor.execute("""
        SELECT array_agg(ST_AsText(geom) ORDER BY ST_Y(geom))
        FROM road_graph.nodes
        WHERE ST_DWithin(geom, ST_SetSRID(ST_Point(0, 0), 2154), 3000)
    """)
    assert fetch_one(cursor)[0] == ["POINT(1000 -500)", "POINT(1000 0)", "POINT(1000 500)"]


def test_merge_two_edges_keeps_node_used_by_other_roads(rollback_db_connection: psycopg.Connection):
    """Merge two edges at a node also used by a road which has not been copied into the editing session:
    the node is kept, and the merged edge is marked as not to be cut at the intersections.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    main_ids = create_test_road(
        cursor, "TEST_MAIN", ["LINESTRING(0 0, 1000 0)", "LINESTRING(1000 0, 2000 0)"]
    )
    create_test_road(cursor, "TEST_OTHER", ["LINESTRING(1000 0, 1000 500)"])
    cursor.execute("SELECT end_node FROM road_graph.edges WHERE id = %s", (main_ids[0],))
    node_id = fetch_one(cursor)[0]
    session_id = create_test_editing_session(cursor, "POINT(0 0)")

    cursor.execute("SELECT road_graph_editing.merge_two_edges(%s, %s)", main_ids)
    cursor.execute("SELECT road_graph.merge_editing_session_data(%s)", (session_id,))
    cursor.execute(
        """
        SELECT id, no_intersection_cutting, ST_Length(geom)
        FROM road_graph.edges
        WHERE road_code = 'TEST_MAIN'
        """
    )
    assert cursor.fetchall() == [(main_ids[0], True, 2000)]
    cursor.execute("SELECT count(*) FROM road_graph.nodes WHERE id = %s", (node_id,))
    assert fetch_one(cursor)[0] == 1


def test_merge_replaces_production_node_without_edge(rollback_db_connection: psycopg.Connection):
    """A production node without edge created after the copy of the data into the editing session
    must not prevent the creation of a node at the same place.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    create_test_road(cursor, "TEST_MAIN", ["LINESTRING(0 0, 1000 0)"])
    session_id = create_test_editing_session(cursor, "POINT(0 0)")
    orphan_id = create_test_node(cursor, "POINT(0 50)")

    # New edge starting at the place of the production node
    cursor.execute("""
        INSERT INTO road_graph_editing.edges (road_code, geom)
        VALUES ('TEST_MAIN', ST_GeomFromText('LINESTRING(0 50, 0 0)', 2154))
        RETURNING id, start_node
    """)
    edge_id, node_id = fetch_one(cursor)
    assert node_id != orphan_id

    cursor.execute("SELECT road_graph.merge_editing_session_data(%s)", (session_id,))
    cursor.execute("SELECT start_node FROM road_graph.edges WHERE id = %s", (edge_id,))
    assert fetch_one(cursor)[0] == node_id
    cursor.execute("SELECT array_agg(id) FROM road_graph.nodes WHERE id IN (%s, %s)", (orphan_id, node_id))
    assert fetch_one(cursor)[0] == [node_id]


def test_editing_session_nodes_without_edge(rollback_db_connection: psycopg.Connection):
    """The nodes without edge inside the polygon are copied into the editing session:
    they are used by the new edges, can be moved, and can be deleted with the check G04.
    The nodes outside the polygon are not copied.
    The changes are rolled back at the end of the test."""
    cursor = rollback_db_connection.cursor()

    create_test_road(cursor, "TEST_MAIN", ["LINESTRING(0 0, 1000 0)"])
    used_id = create_test_node(cursor, "POINT(0 50)")
    moved_id = create_test_node(cursor, "POINT(0 -50)")
    deleted_id = create_test_node(cursor, "POINT(-50 0)")
    outside_id = create_test_node(cursor, "POINT(0 500)")
    orphan_ids = [used_id, moved_id, deleted_id, outside_id]
    session_id = create_test_editing_session(cursor, "POINT(0 0)")
    cursor.execute(
        "SELECT array_agg(id ORDER BY id) FROM road_graph_editing.nodes WHERE id = ANY(%s)",
        (orphan_ids,),
    )
    assert fetch_one(cursor)[0] == [used_id, moved_id, deleted_id]

    # A new edge uses the node located at its start
    cursor.execute("""
        INSERT INTO road_graph_editing.edges (road_code, geom)
        VALUES ('TEST_MAIN', ST_GeomFromText('LINESTRING(0 50, 0 0)', 2154))
        RETURNING start_node
    """)
    assert fetch_one(cursor)[0] == used_id

    # A node is moved and linked to an edge, and another node is created at its previous place
    cursor.execute(
        "UPDATE road_graph_editing.nodes SET geom = ST_Translate(geom, 50, 0) WHERE id = %s",
        (moved_id,),
    )
    cursor.execute("""
        INSERT INTO road_graph_editing.edges (road_code, geom)
        VALUES ('TEST_MAIN', ST_GeomFromText('LINESTRING(0 -50, 50 -50)', 2154))
        RETURNING start_node, end_node
    """)
    new_id, end_id = fetch_one(cursor)
    assert end_id == moved_id
    assert new_id not in orphan_ids

    # The remaining node is found by the check G04 and deleted
    cursor.execute("SELECT road_graph_editing.refresh_graph_issues(ARRAY['G04'])")
    cursor.execute("""
        SELECT id, node_ids FROM road_graph_editing.graph_issues WHERE details->>'node_type' = 'no_edge'
    """)
    issue_id, node_ids = fetch_one(cursor)
    assert node_ids == [deleted_id]
    assert cursor.fetchone() is None
    cursor.execute("SELECT road_graph_editing.fix_stored_graph_issue(%s)", (issue_id,))
    assert fetch_one(cursor)[0]["status"] == "success"

    cursor.execute("SELECT road_graph.merge_editing_session_data(%s)", (session_id,))
    cursor.execute(
        "SELECT id, ST_AsText(geom) FROM road_graph.nodes WHERE id = ANY(%s) ORDER BY id",
        ([*orphan_ids, new_id],),
    )
    assert cursor.fetchall() == [
        (used_id, "POINT(0 50)"),
        (moved_id, "POINT(50 -50)"),
        (outside_id, "POINT(0 500)"),
        (new_id, "POINT(0 -50)"),
    ]
