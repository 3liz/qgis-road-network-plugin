-- Roundabouts: virtual markers at the exits of the roads crossing them
--
-- When a roundabout is created on an existing crossing, the edges inside its circle are deleted:
-- the length of the road inside the roundabout is lost, and the abscissas change between the roundabout
-- and the next marker. A virtual marker created at the exit of the roundabout keeps the previous abscissas,
-- the length inside the roundabout being the straight line distance between the entry and the exit.
--
-- * get_roundabout_crossings lists the roads crossing the roundabouts.
-- * create_roundabout_virtual_markers creates the virtual markers for a roundabout.
-- * create_all_roundabouts_virtual_markers creates them for several roundabouts, in the order of the roads.
-- * clean_digitized_roundabout creates them for the new roundabout if the setting
--   road.graph.roundabout.virtual.markers is 'yes'.

-- get_roundabout_crossings(text[])
CREATE OR REPLACE FUNCTION road_graph.get_roundabout_crossings(_roundabout_codes text[] DEFAULT NULL::text[]) RETURNS TABLE(roundabout_code text, road_code text, entry_edge_id integer, exit_edge_id integer, entry_cumulative real)
    LANGUAGE sql STABLE
    AS $$
    WITH
    -- Nodes of the roundabouts
    roundabout_nodes AS (
        SELECT DISTINCT r.road_code AS roundabout_code, n.node_id
        FROM road_graph.roads AS r
        JOIN road_graph.edges AS e
            ON e.road_code = r.road_code
        CROSS JOIN LATERAL (VALUES (e.start_node), (e.end_node)) AS n(node_id)
        WHERE r.road_type = 'roundabout'
        AND (_roundabout_codes IS NULL OR r.road_code = ANY(_roundabout_codes))
    )
    -- Edges arriving at a roundabout node, whose next edge leaves the same roundabout from another node
    SELECT
        rn_in.roundabout_code, a.road_code,
        a.id AS entry_edge_id, b.id AS exit_edge_id,
        a.end_cumulative AS entry_cumulative
    FROM road_graph.edges AS a
    JOIN road_graph.roads AS r
        ON r.road_code = a.road_code
        AND r.road_type != 'roundabout'
    JOIN roundabout_nodes AS rn_in
        ON rn_in.node_id = a.end_node
    JOIN road_graph.edges AS b
        ON b.id = a.next_edge_id
        AND b.road_code = a.road_code
        AND b.start_node != a.end_node
    JOIN roundabout_nodes AS rn_out
        ON rn_out.node_id = b.start_node
        AND rn_out.roundabout_code = rn_in.roundabout_code
    ORDER BY a.road_code, a.end_cumulative, a.id
    ;
$$;


-- FUNCTION get_roundabout_crossings(_roundabout_codes text[])
COMMENT ON FUNCTION road_graph.get_roundabout_crossings(_roundabout_codes text[]) IS 'Get the roads crossing the given roundabouts, or all the roundabouts if the list is NULL.

A road crosses a roundabout when one of its edges ends at a node of the roundabout,
and its next edge starts at another node of the same roundabout.
The roads which only start or end at the roundabout are not returned,
nor the crossings whose edges are not linked (previous and next edges).

It returns the roundabout code, the road code, the edge arriving at the roundabout (entry),
the edge leaving it (exit) and the cumulative length at the entry, ordered by road and cumulative length.
';


-- create_roundabout_virtual_markers(text, text)
CREATE OR REPLACE FUNCTION road_graph.create_roundabout_virtual_markers(_roundabout_code text, _road_code text DEFAULT NULL::text) RETURNS TABLE(roundabout_code text, road_code text, entry_marker integer, entry_abscissa real, exit_marker integer, exit_abscissa real, length real, marker_id integer, marker_code integer, marker_abscissa real, status text)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Tolerance to compare two references
    reference_tolerance real = 0.05;
    -- Distance under which a marker is at the exit,
    -- or the exit already has the expected abscissa
    exit_tolerance real = 1.0;
    crossing record;
    entry_edge record;
    exit_edge record;
    gap_marker record;
    entry_point geometry;
    exit_point geometry;
    new_marker_code integer;
    new_marker_abscissa real;
    new_marker_id integer;
BEGIN
    -- The roundabout must exist
    IF NOT EXISTS (
        SELECT 1
        FROM road_graph.roads AS r
        WHERE r.road_code = _roundabout_code
        AND r.road_type = 'roundabout'
    ) THEN
        RAISE EXCEPTION 'The road % is not a roundabout', _roundabout_code;
    END IF;

    -- Crossings of the roundabout, in the order of the roads.
    -- The references of the edges are read again at each crossing:
    -- they are calculated again by the trigger of the marker created at the previous crossing
    FOR crossing IN
        SELECT c.*
        FROM road_graph.get_roundabout_crossings(ARRAY[_roundabout_code]) AS c
        WHERE _road_code IS NULL OR c.road_code = _road_code
    LOOP
        SELECT e.* INTO entry_edge FROM road_graph.edges AS e WHERE e.id = crossing.entry_edge_id;
        SELECT e.* INTO exit_edge FROM road_graph.edges AS e WHERE e.id = crossing.exit_edge_id;
        entry_point = ST_EndPoint(entry_edge.geom);
        exit_point = ST_StartPoint(exit_edge.geom);

        roundabout_code = _roundabout_code;
        road_code = crossing.road_code;
        entry_marker = entry_edge.end_marker;
        entry_abscissa = entry_edge.end_abscissa;
        exit_marker = exit_edge.start_marker;
        exit_abscissa = exit_edge.start_abscissa;
        -- Length of the road inside the roundabout: straight line between the entry and the exit
        length = round(ST_Distance(entry_point, exit_point)::numeric, 2)::real;
        marker_id = NULL;
        marker_code = NULL;
        marker_abscissa = NULL;
        new_marker_code = NULL;

        IF entry_marker IS NULL OR exit_marker IS NULL THEN
            -- The entry or the exit has no reference
            status = 'no_reference';
        ELSIF EXISTS (
            SELECT 1
            FROM road_graph.markers AS m
            WHERE m.road_code = crossing.road_code
            AND ST_DWithin(m.geom, exit_point, exit_tolerance)
        ) THEN
            -- A marker of the road is already at the exit, real or virtual: it is kept
            status = 'marker_at_exit';
        ELSIF exit_marker = entry_marker AND abs(exit_abscissa - entry_abscissa) <= reference_tolerance THEN
            -- No marker between the entry and the exit: the abscissa continues from the entry
            new_marker_code = entry_marker;
            new_marker_abscissa = entry_abscissa + length;
        ELSIF exit_marker < entry_marker
            OR (exit_marker = entry_marker AND exit_abscissa < entry_abscissa)
        THEN
            -- The exit reference is before the entry reference
            status = 'wrong_order';
        ELSE
            -- A marker of the road is between the entry and the exit, for example inside the circle:
            -- it gives the exit reference. The abscissa continues from this marker,
            -- located along the straight line between the entry and the exit
            SELECT m.code, m.abscissa, m.geom
            INTO gap_marker
            FROM road_graph.markers AS m
            WHERE m.road_code = crossing.road_code
            AND m.code = exit_marker
            AND m.abscissa <= exit_abscissa + reference_tolerance
            ORDER BY m.abscissa DESC
            LIMIT 1
            ;
            IF gap_marker.code IS NULL THEN
                status = 'no_reference';
            ELSE
                new_marker_code = gap_marker.code;
                new_marker_abscissa = gap_marker.abscissa
                    + length * (1 - ST_LineLocatePoint(ST_MakeLine(entry_point, exit_point), gap_marker.geom));
            END IF;
        END IF;

        IF new_marker_code IS NOT NULL THEN
            new_marker_abscissa = round(new_marker_abscissa::numeric, 2)::real;
            marker_code = new_marker_code;
            marker_abscissa = new_marker_abscissa;
            IF exit_marker = new_marker_code AND abs(exit_abscissa - new_marker_abscissa) <= exit_tolerance THEN
                -- The exit already has the expected reference:
                -- marker at the exit, or virtual marker already created
                status = 'unchanged';
            ELSE
                -- Create the virtual marker at the exit:
                -- its trigger calculates again the references of the road
                new_marker_id = NULL;
                INSERT INTO road_graph.markers (road_code, code, abscissa, is_virtual, geom)
                VALUES (crossing.road_code, new_marker_code, new_marker_abscissa, True, exit_point)
                ON CONFLICT DO NOTHING
                RETURNING id INTO new_marker_id
                ;
                marker_id = new_marker_id;
                status = CASE WHEN new_marker_id IS NULL THEN 'duplicate' ELSE 'created' END;
            END IF;
        END IF;

        RETURN NEXT;
    END LOOP;

    RETURN;
END;
$$;


-- FUNCTION create_roundabout_virtual_markers(_roundabout_code text, _road_code text)
COMMENT ON FUNCTION road_graph.create_roundabout_virtual_markers(_roundabout_code text, _road_code text) IS 'Create a virtual marker at the exit of each road crossing the given roundabout,
to keep the abscissas the road had before the roundabout. If _road_code is given, only this road is processed.

When a roundabout is created on a crossing, the edges inside its circle are deleted: the length of the road
inside the roundabout is lost, and the abscissas change between the roundabout and the next marker.
The virtual marker is created at the start node of the edge leaving the roundabout, with the code of the marker
of the entry and the abscissa of the entry plus the straight line distance between the entry and the exit.
If a marker of the road is between the entry and the exit, for example inside the circle,
the abscissa continues from this marker, located along the straight line between the entry and the exit.
The cumulative lengths do not change.

Several roundabouts between two markers of a road must be processed from upstream to downstream:
use create_all_roundabouts_virtual_markers to process several roundabouts.

It returns a line per crossing road: the references of the entry and the exit before the change,
the straight line distance, the created marker and the status:

* created: the virtual marker has been created,
* unchanged: the exit already has the expected reference, for example a marker at the exit,
  or a virtual marker already created,
* no_reference: the entry or the exit has no reference,
* wrong_order: the exit reference is before the entry reference,
* duplicate: a marker with the same code and abscissa already exists for this road.
';


-- create_all_roundabouts_virtual_markers(text[])
CREATE OR REPLACE FUNCTION road_graph.create_all_roundabouts_virtual_markers(_roundabout_codes text[] DEFAULT NULL::text[]) RETURNS TABLE(roundabout_code text, road_code text, entry_marker integer, entry_abscissa real, exit_marker integer, exit_abscissa real, length real, marker_id integer, marker_code integer, marker_abscissa real, status text)
    LANGUAGE plpgsql
    AS $$
DECLARE
    crossing record;
BEGIN
    -- Process each road crossing each roundabout, in the order of the roads (cumulative length):
    -- the abscissa of a roundabout entry depends on the virtual markers created upstream
    FOR crossing IN
        SELECT c.roundabout_code, c.road_code, min(c.entry_cumulative) AS entry_cumulative
        FROM road_graph.get_roundabout_crossings(_roundabout_codes) AS c
        GROUP BY c.roundabout_code, c.road_code
        ORDER BY c.road_code, min(c.entry_cumulative), c.roundabout_code
    LOOP
        RETURN QUERY
        SELECT v.*
        FROM road_graph.create_roundabout_virtual_markers(crossing.roundabout_code, crossing.road_code) AS v
        ;
    END LOOP;

    RETURN;
END;
$$;


-- FUNCTION create_all_roundabouts_virtual_markers(_roundabout_codes text[])
COMMENT ON FUNCTION road_graph.create_all_roundabouts_virtual_markers(_roundabout_codes text[]) IS 'Create the virtual markers at the exits of the roads crossing the given roundabouts,
or all the roundabouts if the list is NULL (see create_roundabout_virtual_markers).

The roads are processed one after the other, from upstream to downstream: the abscissa of a roundabout entry
depends on the virtual markers created at the previous roundabouts of the road.

It returns the lines of create_roundabout_virtual_markers for all the crossings.
';


-- clean_digitized_roundabout(text)
CREATE OR REPLACE FUNCTION road_graph.clean_digitized_roundabout(_road_code text) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    raise_notice text;
    node_to_delete integer;
    delete_result bool;
    merge_edges_result bool;
    left_node_geom geometry(Point, 2154);
    not_cut_edge_ids text;
BEGIN
    raise_notice = coalesce(current_setting('road.graph.raise.notice', true), 'no');

    -- The circle must be cut by the edges of the roads crossing it:
    -- stop with a clear message if none of its nodes is shared with another road,
    -- for example if the crossing edges are marked as not connected (no_intersection_cutting)
    IF NOT EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        JOIN road_graph.edges AS f
            ON f.road_code != _road_code
            AND (
                f.start_node IN (e.start_node, e.end_node)
                OR f.end_node IN (e.start_node, e.end_node)
            )
        WHERE e.road_code = _road_code
    ) THEN
        -- Edges crossing the circle but marked as not connected
        SELECT string_agg(f.id::text, ', ' ORDER BY f.id)
        INTO not_cut_edge_ids
        FROM road_graph.edges AS e
        JOIN road_graph.edges AS f
            ON f.road_code != _road_code
            AND ST_Intersects(e.geom, f.geom)
        WHERE e.road_code = _road_code
        AND Coalesce(f.no_intersection_cutting, False)
        ;
        RAISE EXCEPTION 'The roundabout % is not connected to any other road: '
            'its circle must cross the edges of the roads, which are then cut by a node. %',
            _road_code,
            CASE
                WHEN not_cut_edge_ids IS NOT NULL
                THEN format(
                    'The edges %s cross it but are marked as not connected (no_intersection_cutting): '
                    'uncheck this field, then draw the circle again.',
                    not_cut_edge_ids
                )
                ELSE 'Draw the circle again so that it crosses the roads.'
            END
        ;
    END IF;

    -- Delete the edges inside the roundabout
    -- and update the roads remainging around the roundabout
    -- (previous & next edge ids).
    -- The edges marked as not to be cut at the intersections (no_intersection_cutting) are kept:
    -- they are at another level than the roundabout, for example a road passing under it
    WITH del AS (
        DELETE FROM road_graph.edges AS d
        WHERE d.road_code != _road_code
        AND NOT Coalesce(d.no_intersection_cutting, False)
        AND ST_ContainsProperly(
            (
            SELECT
            ST_Buffer(ST_Polygonize(geom), 0.1)
            FROM road_graph.edges AS e
            WHERE e.road_code = _road_code
            ),
            d.geom
        ) RETURNING d.id, d.previous_edge_id, d.next_edge_id
    ),
    update_previous AS (
        UPDATE road_graph.edges AS e
        SET next_edge_id = d.next_edge_id
        FROM del AS d
        WHERE e.next_edge_id = d.id
        AND e.id != d.id
    ),
    update_next AS (
        UPDATE road_graph.edges AS e
        SET previous_edge_id = d.previous_edge_id
        FROM del AS d
        WHERE e.previous_edge_id = d.id
        AND e.id != d.id
    )
    SELECT True
    INTO delete_result;

    -- Remove the circle node added add 12 o'clock
    -- by QGIS digitizing tool
    -- We use the merge_edges function which does the job
    SELECT
        INTO node_to_delete
        road_graph.get_upper_roundabout_node_to_delete(
            _road_code
        )
    ;
    IF raise_notice in ('info', 'debug') THEN
        RAISE NOTICE 'Node to delete % ', coalesce(node_to_delete, -1);
    END IF;

    IF node_to_delete IS NOT NULL THEN
        SELECT
            INTO merge_edges_result
            road_graph.merge_edges(
                (SELECT id FROM road_graph.edges WHERE end_node = node_to_delete LIMIT 1),
                (SELECT id FROM road_graph.edges WHERE start_node = node_to_delete LIMIT 1)
            )
        ;
    END IF;

    -- Add marker 0 in the left node
    SELECT
        INTO left_node_geom
        n.geom
    FROM road_graph.nodes AS n
    JOIN road_graph.edges AS e
        ON e.start_node = n.id
    WHERE True
    AND e.road_code = _road_code
    ORDER BY ST_X(n.geom)
    LIMIT 1
    ;
    IF left_node_geom IS NOT NULL AND NOT EXISTS (
        SELECT id
        FROM road_graph.markers
        WHERE road_code = _road_code
        AND "code" = 0
    )
    THEN
        INSERT INTO road_graph.markers (
            road_code, "code", geom, abscissa
        ) VALUES (
            _road_code, 0, left_node_geom, 0
        );
    END IF;

    -- Create the virtual markers at the exits of the roads crossing the roundabout,
    -- to keep the abscissas they had before the roundabout, if asked by the setting
    IF road_graph.get_current_setting('road.graph.roundabout.virtual.markers', 'no') = 'yes' THEN
        PERFORM road_graph.create_roundabout_virtual_markers(_road_code);
    END IF;

    RETURN TRUE;

END;
$$;


-- FUNCTION clean_digitized_roundabout(_road_code text)
COMMENT ON FUNCTION road_graph.clean_digitized_roundabout(_road_code text) IS 'Clean a roundabout digitized by QGIS circle tool:
* delete the edges inside the roundabout, except the edges marked as not to be cut at the intersections
  (no_intersection_cutting), which are at another level, for example a road passing under the roundabout
* remove the circle node added add 12 o''clock
* add a marker for this roundabout if not already present
* if the setting road.graph.roundabout.virtual.markers is yes, create a virtual marker at the exit
  of each road crossing the roundabout, to keep its abscissas (see create_roundabout_virtual_markers)

An exception is raised if the roundabout is not connected to any other road, for example when the edges
crossing the circle are marked as not connected (no_intersection_cutting), and are therefore not cut by it.
';
