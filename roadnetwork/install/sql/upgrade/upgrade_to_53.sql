-- Roads ending on themselves: loop roads (lasso) and closed rings, without a BIS road
--
-- * The previous and next edges calculated by the edge triggers never create a cycle:
--   the last edge of a road which ends on itself has no next edge. A closed ring starts at its first marker:
--   the link to the edge starting there is removed when the ring is closed.
-- * The edges already linked to another edge are not taken anymore as previous or next edge.
-- * get_ordered_edges only joins by proximity the edges without previous or next edge.

-- get_edge_links_cycle(integer, integer, integer)
CREATE OR REPLACE FUNCTION road_graph.get_edge_links_cycle(_edge_id integer, _previous_edge_id integer, _next_edge_id integer) RETURNS integer[]
    LANGUAGE sql STABLE
    AS $$
    WITH RECURSIVE
    -- Follow the next edges from the given next edge, until the given edge is reached.
    -- The given previous edge is followed by the given edge, whatever its stored next edge
    downstream(id, ids) AS (
        SELECT _next_edge_id, ARRAY[_next_edge_id]
        WHERE _next_edge_id IS NOT NULL
        UNION ALL
        SELECT n.next_id, d.ids || n.next_id
        FROM downstream AS d
        JOIN road_graph.edges AS e
            ON e.id = d.id
        CROSS JOIN LATERAL (
            SELECT CASE WHEN d.id = _previous_edge_id THEN _edge_id ELSE e.next_edge_id END AS next_id
        ) AS n
        -- Stop when the given edge is reached, or when an edge is visited twice
        WHERE d.id != _edge_id
        AND n.next_id IS NOT NULL
        AND NOT n.next_id = ANY(d.ids)
    ),
    -- Follow the previous edges from the given previous edge, until the given edge is reached.
    -- The given next edge is preceded by the given edge, whatever its stored previous edge
    upstream(id, ids) AS (
        SELECT _previous_edge_id, ARRAY[_previous_edge_id]
        WHERE _previous_edge_id IS NOT NULL
        UNION ALL
        SELECT p.previous_id, u.ids || p.previous_id
        FROM upstream AS u
        JOIN road_graph.edges AS e
            ON e.id = u.id
        CROSS JOIN LATERAL (
            SELECT CASE WHEN u.id = _next_edge_id THEN _edge_id ELSE e.previous_edge_id END AS previous_id
        ) AS p
        WHERE u.id != _edge_id
        AND p.previous_id IS NOT NULL
        AND NOT p.previous_id = ANY(u.ids)
    )
    -- The edges of the cycle, if the given edge is reached in one direction
    SELECT c.ids
    FROM (
        SELECT d.ids, 1 AS priority FROM downstream AS d WHERE d.id = _edge_id
        UNION ALL
        SELECT u.ids, 2 AS priority FROM upstream AS u WHERE u.id = _edge_id
    ) AS c
    ORDER BY c.priority
    LIMIT 1
    ;
$$;

COMMENT ON FUNCTION road_graph.get_edge_links_cycle(_edge_id integer, _previous_edge_id integer, _next_edge_id integer) IS 'Find the cycle created by the given previous and next edges of an edge, if any.

The next edges are followed from the given next edge, and the previous edges from the given previous edge,
using the stored links of the other edges. The given edge itself is not read from the table:
the function can be used in a BEFORE trigger, before the links of the edge are stored.

It returns the ids of the edges of the cycle, ending with the given edge, or NULL if there is no cycle.
';


-- get_road_start_edge(text, integer[])
CREATE OR REPLACE FUNCTION road_graph.get_road_start_edge(_road_code text, _edge_ids integer[]) RETURNS integer
    LANGUAGE sql STABLE
    SET search_path TO 'public'
    AS $$
    -- The edge starting at the first marker of the road, among the given edges
    SELECT e.id
    FROM road_graph.edges AS e
    JOIN LATERAL (
        SELECT m.geom
        FROM road_graph.markers AS m
        WHERE m.road_code = _road_code
        ORDER BY m.code, m.abscissa
        LIMIT 1
    ) AS m ON True
    WHERE e.road_code = _road_code
    AND e.id = ANY(_edge_ids)
    AND ST_DWithin(ST_StartPoint(e.geom), m.geom, 0.50)
    ORDER BY ST_Distance(ST_StartPoint(e.geom), m.geom), e.id
    LIMIT 1
    ;
$$;

COMMENT ON FUNCTION road_graph.get_road_start_edge(_road_code text, _edge_ids integer[]) IS 'Find, among the given edges of the road, the edge starting at the first marker of the road (less than 50 cm away).

It is used to choose where a closed ring starts: this edge has no previous edge.

It returns the id of the edge, or NULL if none of the given edges starts at the first marker.
';


-- before_edge_insert_or_update
CREATE OR REPLACE FUNCTION road_graph.before_edge_insert_or_update() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    start_point geometry(point);
    end_point geometry(point);
    extremity_node record;
    references_calculated_after boolean;
    references_unchanged boolean;
    distance real;
    start_references jsonb;
    end_references jsonb;
    marker_zero record;
    raise_notice text;
    edge_road record;
    is_roundabout boolean;
    has_changed_road_code boolean;
    is_reversed boolean;
    starts_at_road_start boolean;
    chosen_links record;
	v_sqlstate text;
	v_message text;
	v_context text;
BEGIN
    -- Trigger disabled by session variable
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
    THEN
        RETURN NEW;
    END IF;

    -- log level
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');

    -- Get road
    SELECT INTO edge_road
        r.*
    FROM road_graph.roads AS r
    WHERE r.road_code = NEW.road_code
    ;
    IF edge_road.id IS NULL THEN
        RAISE EXCEPTION 'The road code given for this edge does not exist !';
    END IF;

    -- check if edge is a part of a roundabout
    is_roundabout = (edge_road.road_type = 'roundabout');
    IF raise_notice IN ('info', 'debug') THEN
        RAISE NOTICE '% BEFORE edge % n° %, edge is_roundabout %,
        %',
            repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, is_roundabout,
            to_json(edge_road)
        ;
    END IF;

    -- If it is a new roundabout, reverse the geometry if needed
    -- QGIS digitizing circle tool create counter-clockwise polygons
    IF is_roundabout AND ST_IsRing(NEW.geom) AND ST_IsPolygonCW(ST_MakePolygon(NEW.geom))
    THEN
        NEW.geom = ST_Reverse(NEW.geom);
    END IF;

    -- For UPDATE, check if the road_code has changed
    -- If so, we need to empty the next_edge_id and previous_edge_id to avoid wrong calculations
    has_changed_road_code = false;
    IF NOT is_roundabout
        AND TG_OP = 'UPDATE'
        AND Coalesce(OLD.road_code, '') != Coalesce(NEW.road_code, '')
    THEN
        has_changed_road_code = true;
        IF Coalesce(OLD.previous_edge_id, -1) = Coalesce(NEW.previous_edge_id, -1) THEN
            NEW.previous_edge_id = NULL;
        END IF;
        IF Coalesce(OLD.next_edge_id, -1) = Coalesce(NEW.next_edge_id, -1) THEN
            NEW.next_edge_id = NULL;
        END IF;
    END IF;

    -- For UPDATE, check if the geometry has only been reversed.
    -- ST_Equals does not take the direction into account: ST_OrderingEquals is used below
    -- to detect any change of the geometry, including its direction
    is_reversed = (
        TG_OP = 'UPDATE'
        AND ST_Equals(NEW.geom, OLD.geom) IS TRUE
        AND NOT ST_OrderingEquals(NEW.geom, OLD.geom)
    );
    -- The previous and next edges of a reversed edge must be calculated again,
    -- unless they have been given
    IF is_reversed AND NOT is_roundabout AND NOT has_changed_road_code THEN
        IF Coalesce(OLD.previous_edge_id, -1) = Coalesce(NEW.previous_edge_id, -1) THEN
            NEW.previous_edge_id = NULL;
        END IF;
        IF Coalesce(OLD.next_edge_id, -1) = Coalesce(NEW.next_edge_id, -1) THEN
            NEW.next_edge_id = NULL;
        END IF;
    END IF;

    -- Create missing nodes if necessary
    -- start & end point
    start_point = ST_StartPoint(NEW.geom);
    end_point = ST_EndPoint(NEW.geom);

    -- The nodes are also searched when the geometry has only been reversed:
    -- the start and end nodes are then swapped
    IF TG_OP = 'INSERT'
    OR (TG_OP = 'UPDATE' AND NOT ST_OrderingEquals(NEW.geom, OLD.geom) AND NEW.geom IS NOT NULL)
    THEN

        -- Get the nodes closer than 0.5 m from the start and end points, and use them.
        -- If not found, create them: only for INSERT,
        -- or for UPDATE if the start_node or end_node value has been deleted

        -- The extremities of an edge not to be cut at the intersections do not split the edges
        -- not to be cut either, for example a road starting on a bridge above another road
        -- (see get_or_create_edge_node)
        PERFORM set_config(
            'road.graph.edge.no.intersection.cutting',
            CASE WHEN Coalesce(NEW.no_intersection_cutting, False) THEN 'yes' ELSE 'no' END,
            true
        );

        -- upstream node
        SELECT INTO extremity_node *
        FROM road_graph.get_or_create_edge_node(
            start_point,
            TG_OP = 'INSERT' OR NEW.start_node IS NULL
        );
        IF extremity_node.node_id IS NOT NULL AND NOT extremity_node.is_created THEN
            IF raise_notice IN ('info', 'debug') THEN
                RAISE NOTICE '% BEFORE edge % n° %, upstream_node NOT NULL : % -> use it',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, extremity_node.node_id
                ;
            END IF;
            -- Update the geometry
            NEW.geom = ST_SetPoint(NEW.geom, 0, extremity_node.node_geom);
            -- Update the node ID in upstream attribute
            NEW.start_node = extremity_node.node_id;
        ELSIF extremity_node.is_created THEN
            NEW.start_node = extremity_node.node_id;
            IF NEW.start_node IS NOT NULL AND raise_notice IN ('info', 'debug') THEN
                RAISE NOTICE '% BEFORE edge % n° %, upstream node created : % %',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, NEW.start_node,
                    ST_AsText(extremity_node.node_geom)
                ;
            END IF;
        END IF;

        -- downstream node
        SELECT INTO extremity_node *
        FROM road_graph.get_or_create_edge_node(
            end_point,
            TG_OP = 'INSERT' OR NEW.end_node IS NULL
        );
        IF extremity_node.node_id IS NOT NULL AND NOT extremity_node.is_created THEN
            IF raise_notice IN ('info', 'debug') THEN
                RAISE NOTICE '% BEFORE edge % n° %, downstream node NOT NULL : % -> use it',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, extremity_node.node_id
                ;
            END IF;
            -- Update the geometry
            NEW.geom = ST_SetPoint(NEW.geom, ST_NPoints(NEW.geom) - 1, extremity_node.node_geom);
            -- Update the node ID in downstream attribute
            NEW.end_node = extremity_node.node_id;
        ELSIF extremity_node.is_created THEN
            NEW.end_node = extremity_node.node_id;
            IF NEW.end_node IS NOT NULL AND raise_notice IN ('info', 'debug') THEN
                RAISE NOTICE '% BEFORE edge % n° %, downstream node created : % %',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, NEW.end_node,
                    ST_AsText(extremity_node.node_geom)
                ;
            END IF;
        END IF;
        PERFORM set_config('road.graph.edge.no.intersection.cutting', 'no', true);
    END IF;

    -- Calculate previous_edge_id and next_edge_id values
    -- for touching edges if the road_code has not changed
    -- The given values are kept. The missing ones are chosen among the touching edges of the road
    -- which are not already linked to another edge, so that the links never create a cycle:
    -- the last edge of a road ending on itself (loop) has no next edge.
    -- When the edge closes a ring, the cycle is accepted only if it contains another edge starting
    -- at the first marker of the road: the trigger after_edge_insert_or_update then removes the link
    -- to this edge, which becomes the first edge of the road
    IF NOT is_roundabout AND NOT has_changed_road_code
        AND (NEW.previous_edge_id IS NULL OR NEW.next_edge_id IS NULL)
    THEN
        -- Does the edge start at the first marker of the road ? It then has no previous edge in a ring
        starts_at_road_start = EXISTS (
            SELECT 1
            FROM (
                SELECT m.geom
                FROM road_graph.markers AS m
                WHERE m.road_code = NEW.road_code
                ORDER BY m.code, m.abscissa
                LIMIT 1
            ) AS m
            WHERE ST_DWithin(start_point, m.geom, 0.50)
        );

        WITH
        -- Candidates for the previous edge: the given one, or the free edges of the road ending at its start node.
        -- An edge is free if it has no next edge, or if its next edge is this edge,
        -- or if its next edge does not start at its end node anymore (wrong link)
        -- The old row of the edge itself is still in the table for an UPDATE, for example when it is reversed
        previous_candidates AS (
            SELECT NEW.previous_edge_id AS id
            WHERE NEW.previous_edge_id IS NOT NULL
            UNION ALL
            SELECT e.id
            FROM road_graph.edges AS e
            WHERE NEW.previous_edge_id IS NULL
            AND e.road_code = NEW.road_code
            AND e.end_node = NEW.start_node
            AND e.id != NEW.id
            AND (
                e.next_edge_id IS NULL
                OR e.next_edge_id = NEW.id
                OR NOT EXISTS (
                    SELECT 1
                    FROM road_graph.edges AS x
                    WHERE x.id = e.next_edge_id
                    AND x.road_code = e.road_code
                    AND x.start_node = e.end_node
                )
            )
            UNION ALL
            -- no previous edge
            SELECT NULL::integer
            WHERE NEW.previous_edge_id IS NULL
        ),
        -- Candidates for the next edge: the given one, or the free edges of the road starting at its end node
        next_candidates AS (
            SELECT NEW.next_edge_id AS id
            WHERE NEW.next_edge_id IS NOT NULL
            UNION ALL
            SELECT e.id
            FROM road_graph.edges AS e
            WHERE NEW.next_edge_id IS NULL
            AND e.road_code = NEW.road_code
            AND e.start_node = NEW.end_node
            AND e.id != NEW.id
            AND (
                e.previous_edge_id IS NULL
                OR e.previous_edge_id = NEW.id
                OR NOT EXISTS (
                    SELECT 1
                    FROM road_graph.edges AS x
                    WHERE x.id = e.previous_edge_id
                    AND x.road_code = e.road_code
                    AND x.end_node = e.start_node
                )
            )
            UNION ALL
            -- no next edge
            SELECT NULL::integer
            WHERE NEW.next_edge_id IS NULL
        ),
        -- Each combination, with the cycle it creates
        combinations AS (
            SELECT
                p.id AS previous_edge_id,
                n.id AS next_edge_id,
                road_graph.get_edge_links_cycle(NEW.id, p.id, n.id) AS cycle
            FROM previous_candidates AS p
            CROSS JOIN next_candidates AS n
        )
        SELECT INTO chosen_links
            c.previous_edge_id, c.next_edge_id
        FROM combinations AS c
        WHERE TRUE
        -- No previous edge for an edge starting at the first marker of the road, when it would close a ring
        AND NOT (
            starts_at_road_start AND c.cycle IS NOT NULL
            AND NEW.previous_edge_id IS NULL AND c.previous_edge_id IS NOT NULL
        )
        -- No cycle, unless another edge of the cycle starts at the first marker of the road,
        -- and is not the next edge, whose link would be removed just after its creation
        AND (
            c.cycle IS NULL
            OR road_graph.get_road_start_edge(
                NEW.road_code,
                array_remove(array_remove(c.cycle, NEW.id), c.next_edge_id)
            ) IS NOT NULL
        )
        ORDER BY
            -- as many links as possible
            (c.previous_edge_id IS NOT NULL)::integer + (c.next_edge_id IS NOT NULL)::integer DESC,
            -- the previous edge rather than the next edge
            (c.previous_edge_id IS NOT NULL) DESC,
            c.previous_edge_id, c.next_edge_id
        LIMIT 1
        ;
        NEW.previous_edge_id = chosen_links.previous_edge_id;
        NEW.next_edge_id = chosen_links.next_edge_id;
    END IF;

    -- Move marker 0 if needed
    -- If the first edge of the road has changed
    -- move it to the start_point of the changed geometry
    -- The marker 0 is not moved when the geometry has only been reversed: it stays at the start of the road
    IF TG_OP = 'UPDATE'
        AND NOT is_roundabout
        AND NOT has_changed_road_code
        AND NOT is_reversed
        AND OLD.start_abscissa = 0 AND NEW.start_abscissa = 0
        AND OLD.start_cumulative = 0 AND NEW.start_cumulative = 0
        AND OLD.start_marker = 0 AND NEW.start_marker = 0
        AND OLD.road_code = NEW.road_code
        AND NOT ST_Equals(ST_StartPoint(NEW.geom), ST_StartPoint(OLD.geom))
    THEN
        -- Do not run the function update_edge_references
        -- on the road triggered inside the after_marker_insert_or_update_or_delete
        -- trigger since it will already been triggered with the edge geometry change
        SET LOCAL road.graph.edge.ref.calc.disabled = 'yes';
        UPDATE road_graph.markers AS m
        SET geom = ST_StartPoint(NEW.geom)
        WHERE m.road_code = NEW.road_code
        AND m.code = 0
        AND ST_Equals(m.geom, ST_StartPoint(OLD.geom))
        ;
        SET LOCAL road.graph.edge.ref.calc.disabled = 'no';
    END IF;

    -- Calculate references
    -- They are not calculated for an UPDATE:
    -- * if the trigger after_edge_insert_or_update will calculate again the references
    --   of all the edges of the road (same condition as in this trigger function):
    --   the references calculated here would be overwritten,
    -- * or if the geometry, the road and the references have not been changed, for example
    --   when only another field has been modified: the references are still right.
    -- They are always calculated for an INSERT: the start cumulative is used to order
    -- the edges of the road (see get_ordered_edges)
    references_calculated_after = False;
    references_unchanged = False;
    IF TG_OP = 'UPDATE' THEN
        references_calculated_after = (
            (
                NOT ST_OrderingEquals(OLD.geom, NEW.geom)
                OR Coalesce(OLD.previous_edge_id, -1) != NEW.previous_edge_id
                OR Coalesce(OLD.next_edge_id, -1) != NEW.next_edge_id
            ) IS TRUE
            AND road_graph.get_current_setting('road.graph.edge.ref.calc.disabled', 'no') = 'no'
        );
        references_unchanged = (
            ST_OrderingEquals(OLD.geom, NEW.geom) IS TRUE
            AND OLD.road_code = NEW.road_code
            AND (
                NEW.start_marker, NEW.start_abscissa, NEW.start_cumulative,
                NEW.end_marker, NEW.end_abscissa, NEW.end_cumulative
            ) IS NOT DISTINCT FROM (
                OLD.start_marker, OLD.start_abscissa, OLD.start_cumulative,
                OLD.end_marker, OLD.end_abscissa, OLD.end_cumulative
            )
        );
    END IF;
    IF NOT is_roundabout
        AND NOT references_calculated_after
        AND NOT references_unchanged
    THEN
        BEGIN
            -- start point
            SELECT INTO start_references
                road_graph.get_reference_from_point(start_point, NEW.road_code) AS ref
            ;
            NEW.start_marker = (start_references->>'marker_code')::text::integer;
            NEW.start_abscissa = (start_references->>'abscissa')::text::real;
            NEW.start_cumulative = (start_references->>'cumulative')::text::real;

            -- end point
            SELECT INTO end_references
                road_graph.get_reference_from_point(end_point, NEW.road_code) AS ref
            ;
            NEW.end_marker = (end_references->>'marker_code')::text::integer;
            NEW.end_abscissa = (end_references->>'abscissa')::text::real;
            NEW.end_cumulative = (end_references->>'cumulative')::text::real;

        EXCEPTION WHEN OTHERS THEN
            IF raise_notice IN ('info', 'debug') THEN
                GET STACKED DIAGNOSTICS
                    v_sqlstate = returned_sqlstate,
                    v_message = message_text,
                    v_context = pg_exception_context
                ;
                RAISE NOTICE '% BEFORE edge % n° %, NEW references NOT calculated, error = %',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP,
                    NEW.id, v_sqlstate || ' - ' || v_message
                ;
            END IF;
        END;
    END IF;

    RETURN NEW;
END;
$$;

COMMENT ON FUNCTION road_graph.before_edge_insert_or_update() IS 'During the creation or modification of an edge, we verify that the upstream and downstream nodes exist
within 50 cm of the start and end of the edge. If they do, we use them
and update the edge geometry so that the start and end are exactly on these nodes.
Otherwise, we create the missing nodes.
Additionally, during the creation of an edge, if the road code is provided and no marker 0 exists for this road,
we automatically create one at the start of the edge.
During the modification of an edge, if the starting point of the edge is modified and the marker 0 of the road is positioned at this starting point,
we move marker 0 to this new starting point.
When the geometry of an edge is only reversed, its start and end nodes are swapped,
its previous and next edges are calculated again, and the marker 0 is not moved.
The missing previous and next edges are chosen among the edges of the road touching the edge and not linked
to another edge, without creating a cycle: the last edge of a road ending on itself has no next edge.
A closed ring starts at the first marker of the road (see after_edge_insert_or_update).
Finally, we calculate the references (marker, abscissa, cumulative) for the start and end of the edge
based on its geometry and position on the road.
';


-- after_edge_insert_or_update
CREATE OR REPLACE FUNCTION road_graph.after_edge_insert_or_update() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    crossing_node record;
    touching_node record;
    new_node_id integer;
    deleted_node_ids integer[];
    id_new_edge integer;
    created_nodes_at_intersection integer[];
    node_to_be_deleted integer;
    node_already_deleted integer;
    update_edge_references_result boolean;
    raise_notice text;
    cascade_edge_id integer;
    edge_road record;
    is_roundabout boolean;
    previous_ref_calc_disabled text;
    cycle_edge_ids integer[];
    ring_start_edge_id integer;
BEGIN
    -- Trigger disabled by session variable
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
    THEN
        RETURN NEW;
    END IF;

    -- Check if we must log
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');

    -- Notice used for big imports
    RAISE NOTICE '% AFTER edge % n° % - Start',
        repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id
    ;

    -- Get edge road
    SELECT INTO edge_road
        r.*
    FROM road_graph.roads AS r
    WHERE r.road_code = NEW.road_code
    ;
    IF edge_road.id IS NULL THEN
        RAISE EXCEPTION 'The road code given for this edge does not exist !';
    END IF;
    is_roundabout = (edge_road.road_type = 'roundabout');

    IF TG_OP = 'UPDATE' THEN
        -- UPDATE - Move related upstream and downstream nodes if needed
        IF NOT ST_Equals(ST_StartPoint(OLD.geom), ST_StartPoint(NEW.geom))
            -- not just an inversion
            AND NOT (NEW.geom = ST_Reverse(OLD.geom))
        THEN
            -- Update upstream node if needed
            -- Declare that the node is the extremity of the edge:
            -- the edges under it will be split, even if their field no_intersection_cutting is True,
            -- unless the edge itself must not be cut at the intersections
            IF NOT Coalesce(NEW.no_intersection_cutting, False) THEN
                SET LOCAL road.graph.node.edge.extremity = 'yes';
            END IF;
            UPDATE road_graph.nodes AS n
            SET geom = ST_StartPoint(NEW.geom)
            WHERE n.id = NEW.start_node
            AND NOT ST_Equals(n.geom, ST_StartPoint(NEW.geom))
            ;
            SET LOCAL road.graph.node.edge.extremity = 'no';
        END IF;
        IF NOT ST_Equals(ST_EndPoint(OLD.geom), ST_EndPoint(NEW.geom))
            -- not just an inversion
            AND NOT (NEW.geom = ST_Reverse(OLD.geom))
        THEN
            -- Update downstream node if needed
            -- Declare that the node is the extremity of the edge:
            -- the edges under it will be split, even if their field no_intersection_cutting is True,
            -- unless the edge itself must not be cut at the intersections
            IF NOT Coalesce(NEW.no_intersection_cutting, False) THEN
                SET LOCAL road.graph.node.edge.extremity = 'yes';
            END IF;
            UPDATE road_graph.nodes AS n
            SET geom = ST_EndPoint(NEW.geom)
            WHERE n.id = NEW.end_node
            AND NOT ST_Equals(n.geom, ST_EndPoint(NEW.geom))
            ;
            SET LOCAL road.graph.node.edge.extremity = 'no';
        END IF;

        -- Check if old referenced nodes are still referenced by edges
        -- If not, delete them
        -- Get node ID which has been manually deleted by user
        -- and must not be deleted twice
        node_already_deleted = road_graph.get_current_setting('road.graph.node.already.deleted', '-1');

        -- Upstream node
        IF OLD.start_node != NEW.start_node THEN
            WITH del AS (
                DELETE FROM road_graph.nodes
                WHERE id = OLD.start_node
                AND id != node_already_deleted
                AND NOT EXISTS (
                    SELECT id
                    FROM road_graph.edges
                    WHERE start_node = OLD.start_node
                    OR end_node = OLD.start_node
                )
                RETURNING id
            ) SELECT array_agg(id) INTO deleted_node_ids
            FROM del
            ;

            IF raise_notice IN ('info', 'debug') AND deleted_node_ids IS NOT NULL THEN
                RAISE NOTICE '% AFTER edge % n° %, unreferenced upstream nodes deleted : %',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, array_to_string(deleted_node_ids, ', ')
                ;
            END IF;
        END IF;

        -- Downstream node
        IF OLD.end_node != NEW.end_node THEN
            WITH del AS (
                DELETE FROM road_graph.nodes
                WHERE id = OLD.end_node
                AND id != node_already_deleted
                AND NOT EXISTS (
                    SELECT id
                    FROM road_graph.edges
                    WHERE start_node = OLD.end_node
                    OR end_node = OLD.end_node
                )
                RETURNING id
            ) SELECT array_agg(id) INTO deleted_node_ids
            FROM del
            ;
            IF raise_notice IN ('info', 'debug') AND deleted_node_ids IS NOT NULL THEN
                RAISE NOTICE '% AFTER edge % n° %, unreferenced downstream nodes deleted : %',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, array_to_string(deleted_node_ids, ', ')
                ;
            END IF;
        END IF;
    END IF;

    -- Cascade changes made on previous_edge_id and next_edge_id
    -- For roundabout, do not do it
    -- (this is a choice, to let the user choose the first road and position manually the marker 0)
    -- The cascading changes are only made when the edge is inserted or its previous or next edge has changed:
    -- the references of the road are then calculated at the end of this function.
    -- Do not calculate them for each updated neighbour edge
    previous_ref_calc_disabled = road_graph.get_current_setting('road.graph.edge.ref.calc.disabled', 'no');
    PERFORM set_config('road.graph.edge.ref.calc.disabled', 'yes', true);
    -- When the geometry has only been reversed, the edges of the road which referenced this edge
    -- as their next or previous edge do not follow it anymore: their reference to this edge is removed,
    -- and their trigger calculates again their next or previous edge
    IF TG_OP = 'UPDATE'
        AND NOT is_roundabout
        AND ST_Equals(NEW.geom, OLD.geom) IS TRUE
        AND NOT ST_OrderingEquals(NEW.geom, OLD.geom)
    THEN
        UPDATE road_graph.edges AS e
        SET next_edge_id = NULL
        WHERE e.road_code = NEW.road_code
        AND e.id != NEW.id
        AND e.next_edge_id = NEW.id
        AND e.id IS DISTINCT FROM NEW.previous_edge_id
        ;
        UPDATE road_graph.edges AS e
        SET previous_edge_id = NULL
        WHERE e.road_code = NEW.road_code
        AND e.id != NEW.id
        AND e.previous_edge_id = NEW.id
        AND e.id IS DISTINCT FROM NEW.next_edge_id
        ;
    END IF;
    -- previous edge id
    IF (TG_OP = 'INSERT' AND NEW.previous_edge_id IS NOT NULL AND NOT is_roundabout)
        OR (TG_OP = 'UPDATE' AND NEW.previous_edge_id != Coalesce(OLD.previous_edge_id, -1) AND NOT is_roundabout)
    THEN
        UPDATE road_graph.edges AS e
        SET next_edge_id = NEW.id
        WHERE TRUE
        AND e.road_code = NEW.road_code
        AND e.id != NEW.id
        AND e.id = NEW.previous_edge_id
        AND (e.next_edge_id IS NULL OR e.next_edge_id != NEW.id)
        RETURNING e.id
        INTO cascade_edge_id
        ;
        IF raise_notice IN ('info', 'debug') AND cascade_edge_id IS NOT NULL THEN
            RAISE NOTICE '% AFTER edge % n° %, cascade changes on previous edge id : changes made on edge n° %',
                repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id,
                cascade_edge_id
            ;
        END IF;

    END IF;
    -- next edge id
    IF (TG_OP = 'INSERT' AND NEW.next_edge_id IS NOT NULL AND NOT is_roundabout)
        OR (TG_OP = 'UPDATE' AND NEW.next_edge_id != Coalesce(OLD.next_edge_id, -1) AND NOT is_roundabout)
    THEN
        UPDATE road_graph.edges AS e
        SET previous_edge_id = NEW.id
        WHERE TRUE
        AND e.road_code = NEW.road_code
        AND e.id != NEW.id
        AND e.id = NEW.next_edge_id
        AND (e.previous_edge_id IS NULL OR e.previous_edge_id != NEW.id)
        RETURNING e.id
        INTO cascade_edge_id
        ;
        IF raise_notice IN ('info', 'debug') AND cascade_edge_id IS NOT NULL THEN
            RAISE NOTICE '% AFTER edge % n° %, cascade changes on next edge id : changes made on edge n° %',
                repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id,
                cascade_edge_id
            ;
        END IF;
    END IF;
    -- Set back the value
    PERFORM set_config('road.graph.edge.ref.calc.disabled', previous_ref_calc_disabled, true);

    -- When the links of the edge close a ring, the ring starts at the first marker of the road:
    -- the link to the edge starting there is removed, so that the links never create a cycle.
    -- The triggers are disabled: they would calculate again the removed links
    IF NOT is_roundabout
        AND (
            TG_OP = 'INSERT'
            OR Coalesce(OLD.previous_edge_id, -1) != Coalesce(NEW.previous_edge_id, -1)
            OR Coalesce(OLD.next_edge_id, -1) != Coalesce(NEW.next_edge_id, -1)
        )
    THEN
        cycle_edge_ids = road_graph.get_edge_links_cycle(NEW.id, NEW.previous_edge_id, NEW.next_edge_id);
        IF cycle_edge_ids IS NOT NULL THEN
            ring_start_edge_id = road_graph.get_road_start_edge(NEW.road_code, cycle_edge_ids);
        END IF;
        IF ring_start_edge_id IS NOT NULL THEN
            PERFORM set_config('road.graph.disable.trigger', '1', true);
            UPDATE road_graph.edges AS e
            SET next_edge_id = NULL
            WHERE e.road_code = NEW.road_code
            AND e.next_edge_id = ring_start_edge_id
            AND e.id = ANY(cycle_edge_ids)
            ;
            UPDATE road_graph.edges AS e
            SET previous_edge_id = NULL
            WHERE e.id = ring_start_edge_id
            ;
            PERFORM set_config('road.graph.disable.trigger', '0', true);
            IF raise_notice IN ('info', 'debug') THEN
                RAISE NOTICE '% AFTER edge % n° %, ring closed: link to the first edge n° % removed',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, ring_start_edge_id
                ;
            END IF;
        END IF;
    END IF;

    -- For UPDATE, if the edge road_code has changed,
    -- we must also edit the previous and next edge ids of the old road edges
    IF TG_OP = 'UPDATE'
        AND OLD.road_code IS NOT NULL
        AND Coalesce(NEW.road_code, '') != OLD.road_code
    THEN
        -- Update OLD previous edge field "next_edge_id" if concerned
        UPDATE road_graph.edges AS e
        SET next_edge_id = OLD.next_edge_id
        WHERE TRUE
        -- same road
        AND e.road_code = OLD.road_code
        -- reference as the next_edge_id by the OLD edge
        AND e.next_edge_id = OLD.id
        AND e.id != NEW.id
        ;
        -- Update OLD next edge field "previous_edge_id" if concerned
        UPDATE road_graph.edges AS e
        SET previous_edge_id = OLD.previous_edge_id
        WHERE TRUE
        -- same road
        AND e.road_code = OLD.road_code
        -- reference as the previous_edge_id by the OLD edge
        AND e.previous_edge_id = OLD.id
        AND e.id != NEW.id
        ;
    END IF;

    -- For INSERT OR UPDATE
    -- Create nodes at intersection with other edges if needed
    -- This will then run the trigger after_node_insert_or_update
    -- which will eventually split the edges intersecting this NEW edge
    -- DO IT ONLY FOR GEOMETRIES INSIDE THE EDITION AREA
    -- DO IT ONLY FOR EDGES WITH THE SAME LEVEL
    created_nodes_at_intersection = ARRAY[]::integer[];
    -- Beware of the parentheses: AND has a higher precedence than OR,
    -- and the test on the variable must also be applied for INSERT
    IF (TG_OP = 'INSERT' OR (TG_OP = 'UPDATE' AND NOT ST_Equals(OLD.geom, NEW.geom)))
        -- avoid infinite loop and self-crossing
        AND road_graph.get_current_setting('road.graph.edge.crossing.node.creation.pending', 'no') != 'yes'

    THEN
        IF raise_notice IN ('info', 'debug') THEN
            RAISE NOTICE '% AFTER edge % n° %, no_intersection_cutting %, crossing node test',
                repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id,
                NEW.no_intersection_cutting
            ;
        END IF;
        FOR crossing_node IN
            WITH new_nodes AS (
                SELECT
                    ST_Intersection(e.geom, NEW.geom) AS geom
                FROM road_graph.edges AS e
                WHERE e.id != NEW.id
                AND ST_Intersects(e.geom, NEW.geom)
                -- Do not get the intersection if one the edges has the value True in no_intersection_cutting
                AND NOT Coalesce(e.no_intersection_cutting, False)
                AND NOT Coalesce(NEW.no_intersection_cutting, False)
            ),
            -- intersection can produce multipoints
            -- if the edge crosses more than once
            -- We explode into single points
            new_nodes_dumped AS (
                SELECT (ST_Dump(c.geom)).geom AS geom
                FROM new_nodes AS c
            )
            -- Only get points not close to existing nodes
            -- If the road intersects several times the same road
            -- we should transform ST_MultiPoint into ST_Point
            SELECT DISTINCT c.geom
            FROM new_nodes_dumped AS c
            LEFT JOIN road_graph.nodes AS n
                -- check existing nodes in less than 1 m from the NEW edge
                ON ST_DWithin(n.geom, NEW.geom, 1)
                -- only nodes not already very close to the intersected node
                AND ST_DWithin(n.geom, c.geom, 0.50)
            -- this will keep only crossing nodes to use
            WHERE n.id IS NULL
            -- DO NOT USE NODE IF OUTSIDE THE EDITION AREA
            AND ST_Intersects(
                c.geom,
                (
                    SELECT es.geom
                    FROM "road_graph".editing_sessions AS es
                    LIMIT 1
                )
            )
        LOOP
            IF crossing_node.geom IS NOT NULL
                AND ST_GeometryType(crossing_node.geom) = 'ST_Point'
                -- The crossing points are calculated once, before the loop.
                -- Since then, the node could have been created by the cascading changes:
                -- the creation of the previous node has split this edge, and the new parts
                -- have created the nodes at their own intersections.
                -- These nodes are calculated from the rounded coordinates of the parts,
                -- and can be a few centimeters away from this point: check with the same tolerance
                AND NOT EXISTS (
                    SELECT 1
                    FROM road_graph.nodes AS n
                    WHERE ST_DWithin(n.geom, crossing_node.geom, 0.50)
                )
            THEN
                -- Create the missing node, which will trigger the split of the edge
                -- (see the trigger after_node_insert_or_update)
                -- Set variable to avoid infinite loop & self-crossing detection
                SET LOCAL road.graph.edge.crossing.node.creation.pending = 'yes';
                WITH new_node AS (
                    INSERT INTO road_graph.nodes
                    (geom)
                    VALUES
                    (crossing_node.geom)
                    ON CONFLICT ON CONSTRAINT nodes_geom_key DO NOTHING
                    RETURNING id
                )
                SELECT id
                FROM new_node
                INTO new_node_id
                ;
                -- revert variable back to no
                SET LOCAL road.graph.edge.crossing.node.creation.pending = 'no';

                IF new_node_id IS NOT NULL THEN
                    created_nodes_at_intersection = created_nodes_at_intersection || new_node_id;
                    IF raise_notice IN ('info', 'debug') THEN
                        RAISE NOTICE '% AFTER edge % n° %, crossing node created : % %',
                            repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, new_node_id,
                            (SELECT ST_AsText(geom) FROM road_graph.nodes WHERE id = new_node_id)
                        ;
                    END IF;
                END IF;
            END IF;
        END LOOP;

        -- Also split this NEW edge if it touches other nodes
        -- (but not by its start or end point)
        -- We do it by updating the already existing nodes
        -- this will run the trigger after_node_update which will split the corresponding edge
        -- WARNING : this should not be done if this node concerns only two edges already been merging
        node_to_be_deleted = road_graph.get_current_setting('road.graph.merge.edges.useless.node', '-1');

        -- RAISE NOTICE '% AFTER edge % n° %, list touching nodes, useless node = %',
        ---    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, node_to_be_deleted
        -- ;
        FOR touching_node IN
            SELECT DISTINCT
                n.*
            FROM road_graph.nodes AS n
            WHERE True
            -- Do not split the NEW edge if it has the value True in no_intersection_cutting
            AND NOT Coalesce(NEW.no_intersection_cutting, False)
            -- "intersecting" the NEW edge
            AND ST_DWithin(n.geom, NEW.geom, 0.50)
            AND n.id NOT IN (NEW.start_node, NEW.end_node)
            -- but not touching its start or end point
            AND NOT ST_DWithin(n.geom, ST_StartPoint(NEW.geom), 0.50)
            AND NOT ST_DWithin(n.geom, ST_EndPoint(NEW.geom), 0.50)
            -- node not created above from edges intersections
            -- avoid creation of useless nodes
            AND NOT (n.id = ANY(Coalesce(created_nodes_at_intersection, array[]::integer[])))
            -- node not concerned by two edges already been merging
            -- to avoid infinite loop
            -- The variable road.graph.merge.edges.useless.node is set in the function road_graph.merge_edges
            AND n.id != node_to_be_deleted::integer
            -- DO NOT USE NODE IF OUTSIDE THE EDITION AREA
            AND ST_Intersects(
                n.geom,
                (
                    SELECT es.geom
                    FROM "road_graph".editing_sessions AS es
                    LIMIT 1
                )
            )
        LOOP
            IF raise_notice IN ('info', 'debug') THEN
                RAISE NOTICE '% AFTER EDGE % n° % start % end %, update existing node under new edge to launch the split : % %',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id,
                NEW.start_node, NEW.end_node,
                    touching_node.id, ST_AsText(touching_node.geom)
                ;
            END IF;

            IF road_graph.get_current_setting('road.graph.edge.update.touching.node', 'no') != 'yes'
            THEN
                SET LOCAL road.graph.edge.update.touching.node = 'yes';
                -- We do not create a new node (constraint on same geometry)
                -- but juste move a little bit the existing node to run
                -- the trigger after_node_insert_or_update which will run the split function
                WITH up AS (
                    UPDATE road_graph.nodes AS n
                    SET geom = ST_Translate(geom, 0.01, 0.01)
                    WHERE id = touching_node.id
                    RETURNING id
                )
                SELECT id INTO new_node_id
                FROM up
                ;
                SET LOCAL road.graph.edge.update.touching.node = 'no';
                IF raise_notice IN ('info', 'debug') THEN
                    RAISE NOTICE '% AFTER EDGE % N° %, NEW node created in same node place: %',
                        REPEAT('    ', pg_trigger_depth()::INTEGER), TG_OP, NEW.id, new_node_id
                    ;
                END IF;
            END IF;
        END LOOP;
    END IF;

    -- Create a new marker feature with code 0 if needed
    IF TG_OP IN ('INSERT', 'UPDATE')
        AND NEW.geom IS NOT NULL
        AND NEW.previous_edge_id IS NULL
        AND NEW.road_code IS NOT NULL
        AND NOT is_roundabout
        AND Coalesce(edge_road.road_type, '') NOT IN ('roundabout')
        -- the road does not have any marker yet (new road)
        -- Do not test only the marker 0: some roads do not start with the marker 0
        AND NOT EXISTS (
            SELECT m.id
            FROM road_graph.markers AS m
            WHERE m.road_code = NEW.road_code
        )
        -- There is no edge with the same road_code and without previous_edge_id (which means the first edge of the road)
        AND NOT EXISTS (
            SELECT e.id
            FROM road_graph.edges AS e
            WHERE e.road_code = NEW.road_code
            AND e.id != NEW.id
            AND (
                e.previous_edge_id IS NULL
                OR ST_DWithin(ST_EndPoint(e.geom), ST_StartPoint(NEW.geom), 0.50)
            )
        )
    THEN
        INSERT INTO road_graph.markers (road_code, code, abscissa, geom)
        VALUES (NEW.road_code, 0, 0, ST_StartPoint(NEW.geom))
        ON CONFLICT DO NOTHING
        ;
    END IF;

    -- Calculate references of the edge whole road
    -- Beware to choose correct conditions
    -- For roundabout, do not do it
    -- (this is a choice, to let the user choose the first road and marker)
    IF NOT is_roundabout THEN
        IF TG_OP = 'INSERT'
        OR (
            TG_OP = 'UPDATE' AND (
                -- The references are also calculated when the geometry has only been reversed
                NOT ST_OrderingEquals(OLD.geom, NEW.geom)
                OR Coalesce(OLD.previous_edge_id, -1) != NEW.previous_edge_id
                OR Coalesce(OLD.next_edge_id, -1) != NEW.next_edge_id
            )
        )
        THEN
            IF road_graph.get_current_setting('road.graph.edge.ref.calc.disabled', 'no') = 'no'
            THEN
                IF raise_notice IN ('info', 'debug') THEN
                    RAISE NOTICE '% AFTER EDGE % N° %, update all NEW road edges references: %',
                        REPEAT('    ', pg_trigger_depth()::INTEGER), TG_OP, NEW.id,
                        update_edge_references_result::text
                    ;
                END IF;
                -- Only from the edge, or from its previous edge, whose end point may have moved with the node
                SELECT INTO update_edge_references_result
                    road_graph.update_edge_references(
                        NEW.road_code,
                        NULL,
                        ARRAY[
                            NEW.id,
                            NEW.previous_edge_id,
                            CASE WHEN TG_OP = 'UPDATE' THEN OLD.previous_edge_id END,
                            -- the first edge of a closed ring: all the edges of the road are updated
                            ring_start_edge_id
                        ]
                    )
                ;
            END IF;
        END IF;
    END IF;


    -- Also update old road references if road code has changed
    -- and it remains at least one edge for this old road code
    -- No need, it is done as a consequence of updating the edges
    -- of the OLD road code which referenced this edge in next_edge_id or previous_edge_id

    -- Notice used for big imports
    RAISE NOTICE '% AFTER edge % n° % - End',
        repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id
    ;

    RETURN NEW;
END;
$$;

COMMENT ON FUNCTION road_graph.after_edge_insert_or_update() IS 'Multiples opérations lancées suite à la modification d''un troncon.
Déplacement du noeud initial et terminal liés si besoin.
Suppression des noeuds orphelins si besoin.
Création des noeuds non existants à l''intersection avec les autres edges
seulement pour les edges de même niveau
Quand les liens du tronçon ferment un anneau, le lien vers le tronçon partant du premier repère de la route est supprimé.
';


-- get_ordered_edges
CREATE OR REPLACE FUNCTION road_graph.get_ordered_edges(_road_code text, _initial_id integer DEFAULT '-1'::integer, _direction text DEFAULT 'downstream'::text) RETURNS TABLE(id integer, edge_order integer, road_code text, geom geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    raise_notice text;
    initial_edge record;
BEGIN
    raise_notice = coalesce(current_setting('road.graph.raise.notice', true), 'no');

    -- If there is only on edge for this road, return it directly
    IF (
        SELECT count(*)
        FROM road_graph.edges AS e
        WHERE e.road_code = _road_code
    ) = 1
    THEN
        RETURN QUERY
        SELECT
            e.id, 1 AS edge_order, e.road_code, e.geom
        FROM road_graph.edges AS e
        WHERE e.road_code = _road_code
        ;
        -- RETURN QUERY does not exit the function
        RETURN;
    END IF;

    -- Get initial edge. If not given, get the first road edge
    IF _initial_id = -1 THEN
        IF _direction = 'downstream' THEN
            SELECT into initial_edge
                e.id, e.start_node, e.end_node
            FROM road_graph.edges AS e
            WHERE e.road_code = _road_code
            AND previous_edge_id IS NULL
            ORDER BY start_cumulative, e.id
            LIMIT 1
            ;
            _initial_id = initial_edge.id;
        ELSE
            SELECT INTO initial_edge
                e.id, e.start_node, e.end_node
            FROM road_graph.edges AS e
            WHERE e.road_code = _road_code
            AND next_edge_id IS NULL
            ORDER BY start_cumulative DESC, e.id DESC
            LIMIT 1
            ;
            _initial_id = initial_edge.id;
        END IF;
        IF _initial_id IS NULL THEN
            RAISE NOTICE 'No edge found for the road %s initial edge',
                _road_code
            ;
            -- Do not raise any exception
            -- To allow wrong road_code in managed data
            -- to be silently used
            RETURN;
        END IF;
    ELSE
        SELECT INTO initial_edge
            e.id, e.start_node, e.end_node
        FROM road_graph.edges AS e
        WHERE e.id = _initial_id
        ;
    END IF;
    IF raise_notice in ('info', 'debug') THEN
        RAISE NOTICE 'get_ordered_edges - _initial_id = %',
            _initial_id
        ;
    END IF;

    IF _direction = 'downstream' THEN
        -- Get downstream edges
        RETURN QUERY
        WITH RECURSIVE ordered_edges
        AS(
            -- anchor member
            SELECT
                e.id, next_edge_id,
                -- add id to the list of processed ids
                ARRAY[e.id] AS ids,
                1 AS edge_order,
                e.start_node, e.end_node,
                e.geom --, 0.0::numeric AS distance
            FROM road_graph.edges AS e
            WHERE e.road_code = _road_code AND e.id = _initial_id
            UNION ALL
            -- recursive term
            SELECT
                e.id, e.next_edge_id,
                -- add id to the list of processed ids
                array_append(o.ids, e.id) AS ids,
                o.edge_order + 1 AS edge_order,
                e.start_node, e.end_node,
                e.geom --, ST_Distance(ST_StartPoint(e.geom), ST_EndPoint(o.geom))::numeric AS distance
            FROM road_graph.edges AS e
            JOIN ordered_edges AS o
                ON e.id = o.next_edge_id
                -- for roundabout, when previous and next edge ids are not set:
                -- only between edges without next and previous edge, so that the last edge of a road
                -- ending on itself (loop) is not followed by the first edge of the loop
                OR (
                    o.next_edge_id IS NULL AND e.previous_edge_id IS NULL
                    AND ST_DWithin(ST_StartPoint(e.geom), ST_EndPoint(o.geom), 0.20)
                )
            WHERE e.road_code = _road_code
        	-- avoir infinite loop
            AND NOT (ARRAY[e.id] && o.ids)
        )
        SELECT --DISTINCT ON (o.edge_order)
            o.id, o.edge_order, _road_code AS road_code, o.geom
        FROM ordered_edges AS o
        ORDER BY o.edge_order --, distance
        ;
    ELSE
        RETURN QUERY
        WITH RECURSIVE ordered_edges
        AS(
            -- anchor member
            SELECT
                e.id, previous_edge_id,
                -- add id to the list of processed ids
                ARRAY[e.id] AS ids,
                1 AS edge_order,
                e.start_node, e.end_node,
                e.geom --, 0.0::numeric AS distance
            FROM road_graph.edges AS e
            WHERE e.road_code = _road_code AND e.id = _initial_id
            UNION ALL
            -- recursive term
            SELECT
                e.id, e.previous_edge_id,
                -- add id to the list of processed ids
                array_append(o.ids, e.id) AS ids,
                o.edge_order + 1 AS edge_order,
                e.start_node, e.end_node,
                e.geom --, ST_Distance(ST_EndPoint(e.geom), ST_StartPoint(o.geom))::numeric AS distance
            FROM road_graph.edges AS e
            JOIN ordered_edges AS o
                ON e.id = o.previous_edge_id
                -- for roundabout, when previous and next edge ids are not set:
                -- only between edges without previous and next edge
                OR (
                    o.previous_edge_id IS NULL AND e.next_edge_id IS NULL
                    AND ST_DWithin(ST_EndPoint(e.geom), ST_StartPoint(o.geom), 0.20)
                )
            WHERE e.road_code = _road_code
        	-- avoir infinite loop
            AND NOT (ARRAY[e.id] && o.ids)
        )
        SELECT --DISTINCT ON (o.edge_order)
            o.id, o.edge_order, _road_code AS road_code, o.geom
        FROM ordered_edges AS o
        ORDER BY o.edge_order--, distance
        ;
    END IF;
END;
$$;

COMMENT ON FUNCTION road_graph.get_ordered_edges(_road_code text, _initial_id integer, _direction text) IS 'Get the list of edge id with order for a given road, edge and the direction (downtream or upstream). It always includes the given edge';


-- get_road_linear_objects(text)
CREATE OR REPLACE FUNCTION road_graph.get_road_linear_objects(_road_code text) RETURNS TABLE(road_code text, simple_linestring geometry, closing_multilinestring geometry, edges_multilinestring geometry, marker_locations jsonb, edge_orders jsonb, edge_locations jsonb)
    LANGUAGE sql STABLE
    SET search_path TO 'public'
    AS $$
    WITH
    ordered_edges AS (
        -- get road ordered edges (use previous and next edge ids)
        SELECT o.id, o.road_code, o.edge_order, o.geom
        FROM road_graph.get_ordered_edges(_road_code, -1, 'downstream') AS o
    ),
    touching_edges AS (
        -- For each edge, add a line at the end of it
        -- from the previous edge (lag) end point
        -- to the edge start_point
        SELECT
            o.id, o.road_code, o.edge_order,
            -- closing lines between last end point and edge start point
            ST_MakeLine(
                    Coalesce(
                        ST_EndPoint(LAG(o.geom) OVER(ORDER BY edge_order)),
                        ST_StartPoint(o.geom)
                    ),
                    ST_StartPoint(o.geom)
            ) AS closing_line,
            -- Merge closing lines and edge geometry
            ST_LineMerge(ST_Union(
                ST_MakeLine(
                    Coalesce(
                        ST_EndPoint(LAG(o.geom) OVER(ORDER BY edge_order)),
                        ST_StartPoint(o.geom)
                    ),
                    ST_StartPoint(o.geom)
                ),
                o.geom
            )) AS geom,
            o.geom AS edge_geom
        FROM ordered_edges AS o
        ORDER BY o.edge_order
    ),
    edge_distances AS (
        -- Distance of the end of each edge from the start of the simple linestring
        SELECT
            t.id, t.edge_order,
            sum(ST_Length(t.geom)) OVER(ORDER BY t.edge_order) AS end_distance,
            ST_Length(t.edge_geom) AS edge_length
        FROM touching_edges AS t
    ),
    road_line AS (
        -- Create a single linestring by merging all edge augmented linestrings
        SELECT
            max(t.road_code) AS road_code,
            ST_MakeLine(t.geom ORDER BY t.edge_order) AS geom,
            ST_CollectionExtract(
                ST_MakeValid(
                    ST_Multi(ST_Collect(t.closing_line ORDER BY t.edge_order))
                ),
                2
            ) AS closing_multilinestring,
            ST_CollectionExtract(
                ST_MakeValid(
                    ST_Multi(ST_Collect(t.edge_geom ORDER BY t.edge_order))
                ),
                2
            )  AS edges_multilinestring
        FROM touching_edges AS t
    )
    SELECT
        _road_code AS road_code,
        l.geom AS simple_linestring,
        l.closing_multilinestring,
        l.edges_multilinestring,
        jsonb_object_agg(
            m.id,
            ST_LineLocatePoint(l.geom, m.geom)
        ) AS marker_locations,
        -- Order of the edges, used to choose between two edges at the same distance from a point
        (
            SELECT jsonb_object_agg(eo.id, eo.edge_order)
            FROM (
                SELECT o.id, min(o.edge_order) AS edge_order
                FROM ordered_edges AS o
                GROUP BY o.id
            ) AS eo
        ) AS edge_orders,
        -- Start and end locations of each edge along the simple linestring, as fractions of its length,
        -- used to locate the points of an edge on its own part of the road, when the road passes twice
        -- at the same place (road ending on itself)
        (
            SELECT jsonb_object_agg(
                ed.id,
                jsonb_build_array(
                    least(1, (ed.end_distance - ed.edge_length) / Nullif(ST_Length(l.geom), 0)),
                    least(1, ed.end_distance / Nullif(ST_Length(l.geom), 0))
                )
            )
            FROM (
                SELECT DISTINCT ON (d.id) d.*
                FROM edge_distances AS d
                ORDER BY d.id, d.edge_order
            ) AS ed
        ) AS edge_locations
    FROM
        road_line as l,
        road_graph.markers AS m
    WHERE TRUE
    AND m.road_code = _road_code
    AND l.road_code = _road_code
    GROUP BY l.geom, l.closing_multilinestring, l.edges_multilinestring
    ;
$$;

COMMENT ON FUNCTION road_graph.get_road_linear_objects(_road_code text) IS 'Calculate the geometries of the given road used by the linear referencing tools, and the locations of its markers and edges:

* the simple linestring (no gaps) made by merging all edges linestrings after connecting edges,
* the multilinestring made by collecting all connectors between end and start points, which will help to remove them from linestrings to create the definitive geometry (with gaps),
* the multilinestring of the edges,
* the location of each marker along the simple linestring,
* the order of the edges,
* the start and end locations of each edge along the simple linestring.

The locations are fractions of the length of the simple linestring.

It returns one row, or no row if the road has no edge or no marker.
';


-- build_road_cached_objects(text)
CREATE OR REPLACE FUNCTION road_graph.build_road_cached_objects(_road_code text) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
BEGIN

    -- The cache contains one row per road. It is dropped at the end of the transaction.
    -- Test before to avoid the notice raised by CREATE TABLE IF NOT EXISTS
    IF to_regclass('road_cache') IS NULL THEN
        CREATE TEMPORARY TABLE road_cache (
            road_code text PRIMARY KEY,
            simple_linestring geometry,
            closing_multilinestring geometry,
            edges_multilinestring geometry,
            marker_locations jsonb,
            edge_orders jsonb,
            edge_locations jsonb
        ) ON COMMIT DROP;
    END IF;

    -- Remove the previous cache of the road, which could be outdated
    -- if the road graph has been modified since in the same transaction
    DELETE FROM road_cache AS r
    WHERE r.road_code = _road_code
    ;

    -- The cache is not used for roads with less than 2 edges
    IF (SELECT count(*) FROM road_graph.edges AS e WHERE e.road_code = _road_code) < 2 THEN
        RETURN TRUE;
    END IF;

    INSERT INTO road_cache (
        road_code, simple_linestring, closing_multilinestring, edges_multilinestring,
        marker_locations, edge_orders, edge_locations
    )
    SELECT
        o.road_code, o.simple_linestring, o.closing_multilinestring, o.edges_multilinestring,
        o.marker_locations, o.edge_orders, o.edge_locations
    FROM road_graph.get_road_linear_objects(_road_code) AS o
    ;

    RETURN TRUE;

END;
$$;

COMMENT ON FUNCTION road_graph.build_road_cached_objects(_road_code text) IS 'Calculate the given road geometries used in linear referencing tools & the road marker locations (see get_road_linear_objects):
* the simple linestring (no gaps) made by merging all edges linestrings after connecting edges
* the multilinestring made by collecting all connectors between end and start points, which will help to remove them from linestrings to create the definitive geometry (with gaps)
* the order of the edges, used by get_reference_from_point to avoid calculating it again for each point
* the start and end locations of the edges along the simple linestring

Cached data is stored in the temporary table road_cache, with one row per road, living only until COMMIT.
Each call replaces the row of the given road: the cache of a road must be built again after any modification
of its edges or markers in the same transaction, before using it.
The functions using the cache fall back to the calculation without cache if the road is not in the cache.
';


-- locate_point_on_road_line(geometry, geometry, double precision, double precision, boolean)
CREATE OR REPLACE FUNCTION road_graph.locate_point_on_road_line(_line geometry, _point geometry, _min_location double precision DEFAULT 0, _max_location double precision DEFAULT 1, _last_passage boolean DEFAULT false) RETURNS double precision
    LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
    SET search_path TO 'public'
    AS $$
DECLARE
    first_location double precision;
    last_location double precision;
    tolerance double precision;
    part geometry;
BEGIN
    IF _line IS NULL OR _point IS NULL THEN
        RETURN NULL;
    END IF;

    -- First and last passage of the whole line at the closest distance from the point
    first_location = ST_LineLocatePoint(_line, _point);
    last_location = 1 - ST_LineLocatePoint(ST_Reverse(_line), _point);

    -- Tolerance of 1 cm, as a fraction of the length of the line
    tolerance = 0.01 / Nullif(ST_Length(_line), 0);
    IF tolerance IS NULL THEN
        RETURN first_location;
    END IF;

    -- The line passes once at the closest distance from the point: its location is used.
    -- The given part of the line is only used to choose between several passages
    IF last_location - first_location <= tolerance THEN
        RETURN first_location;
    END IF;

    -- The line passes several times at the closest distance from the point:
    -- the first or last passage is used if it is in the given part of the line
    IF _last_passage AND last_location BETWEEN _min_location - tolerance AND _max_location + tolerance THEN
        RETURN last_location;
    END IF;
    IF first_location BETWEEN _min_location - tolerance AND _max_location + tolerance THEN
        RETURN first_location;
    END IF;
    IF last_location BETWEEN _min_location - tolerance AND _max_location + tolerance THEN
        RETURN last_location;
    END IF;

    -- Otherwise, the point is located on the given part of the line only
    IF _max_location <= _min_location THEN
        RETURN _min_location;
    END IF;
    part = ST_LineSubstring(_line, greatest(_min_location, 0), least(_max_location, 1));
    RETURN _min_location + (_max_location - _min_location) * (
        CASE
            -- the last closest point of the part: locate the point on the reversed part
            WHEN _last_passage THEN 1 - ST_LineLocatePoint(ST_Reverse(part), _point)
            ELSE ST_LineLocatePoint(part, _point)
        END
    );
END;
$$;

COMMENT ON FUNCTION road_graph.locate_point_on_road_line(_line geometry, _point geometry, _min_location double precision, _max_location double precision, _last_passage boolean) IS 'Locate a point along a part of a linestring, between the two given locations (fractions of its length).

When the line passes several times at the closest distance from the point, for example at the node
where a road ends on itself, the first passage in the given part is used, or the last one if _last_passage is True.
When the line passes only once (with a tolerance of 1 cm), the location of the point along the whole line is used,
even if it is not in the given part.

It returns the location of the point, as a fraction of the length of the whole linestring.
';


-- get_road_previous_marker_from_point(text, geometry, boolean, integer, boolean)
-- New parameters _edge_id and _last_passage
DROP FUNCTION IF EXISTS road_graph.get_road_previous_marker_from_point(text, geometry, boolean);
CREATE OR REPLACE FUNCTION road_graph.get_road_previous_marker_from_point(_road_code text, _point geometry, _use_cache boolean DEFAULT false, _edge_id integer DEFAULT NULL::integer, _last_passage boolean DEFAULT false) RETURNS TABLE(id integer, road_code text, code integer, abscissa real, geom geometry, road_linestring_from_marker_to_point geometry, road_linestring_from_start_to_point geometry, closing_multilinestring geometry, is_next_edge_start_marker boolean, cumulative real)
    LANGUAGE plpgsql
    AS $$
DECLARE
    _road_info record;
    _min_location double precision;
    _max_location double precision;
    _point_location double precision;
    _tolerance double precision;
    _previous_marker record;
    _point_is_between_edges boolean;
    _closest_edge_at_5m record;
BEGIN

    -- If there is less than 2 edges, we do not use cache
    -- since it will not be useful and will raise an exception ( by function get_ordered_edges)
    SELECT INTO _use_cache
        CASE
            WHEN (SELECT COUNT(*) FROM road_graph.edges  AS e WHERE e.road_code = _road_code) < 2 THEN False
            ELSE _use_cache
        END
    ;

    -- The road must be in the cache (see build_road_cached_objects).
    -- If not, the calculation is done without cache
    -- Two separate tests: the query on road_cache cannot be planned if the table does not exist
    IF _use_cache AND to_regclass('road_cache') IS NULL THEN
        _use_cache = False;
    END IF;
    IF _use_cache THEN
        IF NOT EXISTS (SELECT 1 FROM road_cache AS r WHERE r.road_code = _road_code) THEN
            _use_cache = False;
        END IF;
    END IF;

    -- Retrieve the road objects such as road simple linestring and closing multilinestring
    -- and also the road markers and edges locations against the simple road linestring
    -- from the temporary table generated beforehand (see update_edge_references),
    -- or calculate them
    IF _use_cache THEN
        SELECT INTO _road_info
            r.simple_linestring,
            r.closing_multilinestring,
            r.edges_multilinestring,
            r.marker_locations,
            r.edge_locations
        FROM road_cache AS r
        WHERE r.road_code = _road_code
        ;
    ELSE
        SELECT INTO _road_info
            r.simple_linestring,
            r.closing_multilinestring,
            r.edges_multilinestring,
            r.marker_locations,
            r.edge_locations
        FROM road_graph.get_road_linear_objects(_road_code) AS r
        ;
    END IF;

    -- Get given _point location against the road simple linestring
    -- If an edge is given, the point is located on the part of the simple linestring made by this edge:
    -- a road can pass twice at the same place, for example at the node where it ends on itself
    _min_location = 0;
    _max_location = 1;
    IF _edge_id IS NOT NULL AND _road_info.edge_locations ? (_edge_id::text) THEN
        _min_location = (_road_info.edge_locations->(_edge_id::text)->>0)::float8;
        _max_location = (_road_info.edge_locations->(_edge_id::text)->>1)::float8;
    END IF;
    _point_location = road_graph.locate_point_on_road_line(
        _road_info.simple_linestring, _point,
        _min_location, _max_location, _last_passage
    );

    -- A marker less than 1 cm after the point is considered as reached: without this tolerance, the references
    -- of a point located on a marker would depend on the rounding of its coordinates
    _tolerance = 0.01 / GREATEST(ST_Length(_road_info.simple_linestring), 0.01);

    -- Get the previous marker
    -- which is the one with the location just before the _point location
    -- We also compute the linestring from the marker to the end of the road
    -- since we can use it to simplify the calcution of the reference from the point
    SELECT
    INTO _previous_marker
        m.id, m.road_code, m.code, m.abscissa, m.geom,
        -- Linestring (with no gaps) between the marker and the point
        ST_LineSubstring(
            _road_info.simple_linestring,
            LEAST((_road_info.marker_locations->>(m.id::text))::float8, _point_location),
            _point_location
        ) AS road_linestring_from_marker_to_point,
        -- Linestring (with no gaps) between the start of the road and the point
        ST_LineSubstring(
            _road_info.simple_linestring,
            0,
            _point_location
        ) AS road_linestring_from_start_to_point,
        -- MultiLinestring of the linestrings generated to close the gaps between edges
        -- used in other functions to remove them from the road linestring parts
        _road_info.closing_multilinestring,
        -- MultiLinestring of the edges (with gaps between edges)
        _road_info.edges_multilinestring,
        -- road simple linestring : the single linestring (with no gaps) made by merging all edges linestrings and closing linestrings
        _road_info.simple_linestring AS road_simple_linestring,
        False AS is_next_edge_start_marker,
        NULL::real as cumulative
    FROM
        road_graph.markers AS m
    WHERE True
    -- Only the markers of the road
    AND m.road_code = _road_code
    AND (_road_info.marker_locations->>(m.id::text))::float8 <= _point_location + _tolerance
    ORDER BY (_road_info.marker_locations->>(m.id::text))::float8 DESC
    LIMIT 1
    ;

    -- Check if the _point is between 2 real edges or close to the edges
    _point_is_between_edges =
    CASE
        WHEN ST_Distance(
                _point,
                _previous_marker.road_simple_linestring
            ) != ST_Distance(
                _point,
                _previous_marker.edges_multilinestring
            )
            THEN True
        ELSE False
    END
    ;

    -- If the point is between two edges (floating in the air),
    -- we get the closest edge start, and replace the return references if needed
    --  |---ID:5-----(4)---------|     there is a gap    X |(7+60)----ID:10-----------|
    --                         4+180                      7+60
    -- the point X should have the references 7+60 if it is close enough to the edge ID 10
    IF _point_is_between_edges IS TRUE THEN
        -- Get the closest edge (tolerance 5m)
        SELECT INTO _closest_edge_at_5m
            e.id,
            e.start_marker, e.start_abscissa, e.start_cumulative,
            _point <-> ST_StartPoint(e.geom) AS distance,
            ST_StartPoint(e.geom) AS geom
        FROM road_graph.edges AS e
        WHERE e.road_code = _road_code
        AND ST_DWithin(ST_StartPoint(e.geom), _point, 5)
        ORDER BY distance
        LIMIT 1
        ;

        IF _closest_edge_at_5m.id IS NOT NULL
            AND Coalesce(_closest_edge_at_5m.start_marker * 10000 + _closest_edge_at_5m.start_abscissa, 0.0)
                > Coalesce(_previous_marker.code * 10000 + _previous_marker.abscissa, 0.0)
        THEN
            -- We should use the next edge start_marker instead of the previous marker code
            _previous_marker.id := _closest_edge_at_5m.id;
            _previous_marker.code := Coalesce(_closest_edge_at_5m.start_marker, 0);
            _previous_marker.abscissa := Coalesce(_closest_edge_at_5m.start_abscissa, 0.0);
            _previous_marker.geom := _closest_edge_at_5m.geom;
            -- Linestring (with no gaps) between the marker and the point
            -- In this case, we adapt and return the same geometry as the one between the start and the point
            _previous_marker.road_linestring_from_marker_to_point := _previous_marker.road_linestring_from_start_to_point;
            -- Declare we have not taken the previous marker, but the start marker of the first next edge
            _previous_marker.is_next_edge_start_marker = True;
            -- we also need the start_cumulative
            _previous_marker.cumulative = _closest_edge_at_5m.start_cumulative;
        END IF;
    END IF;


    -- Return the previous marker data
    RETURN QUERY
    SELECT
        _previous_marker.id, _previous_marker.road_code,
        _previous_marker.code, _previous_marker.abscissa,
        _previous_marker.geom,
        _previous_marker.road_linestring_from_marker_to_point,
        _previous_marker.road_linestring_from_start_to_point,
        _previous_marker.closing_multilinestring,
        _previous_marker.is_next_edge_start_marker,
        _previous_marker.cumulative
    ;

END;
$$;

COMMENT ON FUNCTION road_graph.get_road_previous_marker_from_point(_road_code text, _point geometry, _use_cache boolean, _edge_id integer, _last_passage boolean) IS 'Get the closest upstream marker for the given road from a given point.
This function can use roads cached objects generated beforehand via function build_road_cached_objects.
Or use a full SQL query with no use of temporary tables, depending of the paramter _use_cache

The point is located along the road. When the road passes several times at the closest distance from the point,
for example at the node where a road ends on itself, the first passage is used.
If _edge_id is given, the point is located on the part of the road made by this edge,
and the last passage on this part is used if _last_passage is True (end of an edge ending on its start node).

Illustration
|m0----m1----|  |-m2-m2b----m3----|    p3   m4  |--------m5---|
                 p0     p1                         p2
p0 -> marker is m1
p1 -> marker is m2b (virtual marker with a non-null abscissa)
p2 -> marker is m3
p3 -> marker is m4, since it is the start marker of the first next edge and p3 is not on a real previous edge.

The function also returns:
* the simple linestring (no gaps) made by merging all edges linestrings from the marker to the point
* the simple linestring (no gaps) made by merging all edges linestrings from the start to the point
* the multilinestring made by collecting all connectors between end and start points, which will help to remove them from linestrings to create the definitive geometry (with gaps)
* if the found marker is the start marker of the next edge (for p3-like cases when the point is between two edges)
';


-- get_reference_from_point(geometry, text, boolean, integer, boolean)
-- New parameters _edge_id and _last_passage
DROP FUNCTION IF EXISTS road_graph.get_reference_from_point(geometry, text, boolean);
CREATE OR REPLACE FUNCTION road_graph.get_reference_from_point(_point geometry, _road_code text DEFAULT NULL::text, _use_cache boolean DEFAULT false, _edge_id integer DEFAULT NULL::integer, _last_passage boolean DEFAULT false) RETURNS jsonb
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
DECLARE
    closest_edge record;
    closest_edge_marker record;
    previous_marker record;
    merged_upstream_edges record;
    upstream_road_from_marker record;
    upstream_road_from_start record;
    found_road_code text;
    found_marker_code integer;
    -- double precision and not real: a real converted to numeric only keeps 6 significant digits
    -- for example a cumulative distance of 50955.53 m was rounded to 50955.5 m
    found_abscissa double precision;
    found_offset double precision;
    found_side text;
    found_cumulative double precision;
    cached_edge_orders jsonb;
    raise_notice text;
BEGIN
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');
    IF raise_notice IN ('info', 'debug') THEN
        RAISE NOTICE '% get_reference_from_point - _point = % & _road_code = %',
            REPEAT('    ', pg_trigger_depth()::INTEGER),
            ST_AsText(_point),
            _road_code
        ;
    END IF;

    -- Get the edge order of the road from the cache, if it has been built beforehand
    -- (see build_road_cached_objects)
    IF _use_cache AND _road_code IS NOT NULL AND to_regclass('road_cache') IS NOT NULL THEN
        SELECT INTO cached_edge_orders r.edge_orders
        FROM road_cache AS r
        WHERE r.road_code = _road_code
        ;
    END IF;

    -- Get the closest edge depending on given road_code
    IF _road_code IS NOT NULL THEN
        WITH ordered_ids AS (
            -- Edge order calculated only if not found in the cache
            SELECT o.id, o.edge_order
            FROM road_graph.get_ordered_edges(_road_code, -1, 'downstream') AS o
            WHERE cached_edge_orders IS NULL
            UNION ALL
            SELECT j.key::integer AS id, j.value::integer AS edge_order
            FROM jsonb_each_text(cached_edge_orders) AS j
        )
        SELECT INTO closest_edge
            e.*,
            -- Calculate the distance between the edge and the point
            -- Do not use e.geom <-> _point AS distance
            -- since it can lead to some PostGIS errors if used in the ORDER BY
            -- such as "ERROR:  index returned tuples in wrong order"
            ST_Distance(e.geom, _point) AS distance
        FROM
            road_graph.edges AS e
        INNER JOIN ordered_ids AS o ON e.id = o.id
        -- Limit search for the given road code
        WHERE e.road_code = _road_code
        -- Limit search to 50m
        AND ST_DWithin(e.geom, _point, 50)
        -- we must also order by edge_order, start_cumulative
        -- in case the point catches multiple edges (start and end points)
        -- The given edge is used first
        ORDER BY (e.id = _edge_id) IS TRUE DESC, distance, o.edge_order, e.start_cumulative
        -- Get only the closest edge, with the least edge_order -- start cumulative
        LIMIT 1
        ;
    ELSE
        SELECT INTO closest_edge
            e.*,
            -- Calculate the distance between the edge and the point
            -- Do not use e.geom <-> _point AS distance
            -- since it can lead to some PostGIS errors if used in the ORDER BY
            -- such as "ERROR:  index returned tuples in wrong order"
            ST_Distance(e.geom, _point) AS distance
        FROM
            road_graph.edges AS e
            -- LIMIT search without road_code TO 50m
        WHERE ST_DWithin(e.geom, _point, 50)
        ORDER BY distance
        -- Get only the closest edge
        LIMIT 1
        ;
    END IF;
    IF closest_edge IS NULL THEN
        IF raise_notice = 'debug' THEN
            RAISE NOTICE 'CLOSEST_EDGE is NULL';
        END IF;
        RETURN NULL;
    END IF;
    IF raise_notice = 'debug' THEN
        RAISE NOTICE 'CLOSEST_EDGE %', to_json(closest_edge);
    END IF;

    -- Get road_code
    found_road_code = closest_edge.road_code;

    WITH
    get_previous_marker AS (
        SELECT *
        FROM road_graph.get_road_previous_marker_from_point(
            found_road_code,
            _point,
            _use_cache,
            -- the point is located on the given edge only if this edge has been found
            CASE WHEN closest_edge.id = _edge_id THEN _edge_id END,
            _last_passage
        )
    ),
    marker_data AS (
        SELECT
            -- marker data
            m.*,
            -- Multilinestring from the marker to the point
            ST_Difference(
                -- linestring between the marker and _point
                m.road_linestring_from_marker_to_point,
                -- multilinestring made with connectors between edges end points and start points
                m.closing_multilinestring,
                -- grid size to avoid rounding issues
                0.01
            ) AS upstream_road_from_marker,
            -- Multilinestring from the road start to the point
            ST_Difference(
                -- linestring between the road start and the point
                m.road_linestring_from_start_to_point,
                -- multilinestring made with connectors between edges end points and start points
                m.closing_multilinestring,
                -- grid size to avoid rounding issues
                0.01
            ) AS upstream_road_from_start
        FROM
            get_previous_marker AS m
    )
    SELECT INTO closest_edge_marker
        m.*
    FROM marker_data AS m
    ;

    IF raise_notice = 'debug' THEN
        RAISE NOTICE 'CLOSEST_EDGE_MARKER %', to_json(closest_edge_marker);
        RAISE NOTICE '-';
    END IF;

    -- Calculate values to return based on the generated geometries
    -- If the marker is the next edge start marker, because the point
    -- was not on an edge but between two unconnected edges,
    -- we should take information from this edge.
    found_marker_code = closest_edge_marker.code;
    found_abscissa =
        CASE
            WHEN closest_edge_marker.is_next_edge_start_marker IS NOT TRUE
                THEN ST_Length(closest_edge_marker.upstream_road_from_marker) + closest_edge_marker.abscissa
            ELSE closest_edge_marker.abscissa
        END
    ;
    found_cumulative =
        CASE
            WHEN closest_edge_marker.is_next_edge_start_marker IS NOT TRUE
                THEN Coalesce(ST_Length(closest_edge_marker.upstream_road_from_start), 0)
            ELSE closest_edge_marker.cumulative
        END
    ;
    found_offset =
        CASE
            WHEN closest_edge_marker.is_next_edge_start_marker IS NOT TRUE
                THEN closest_edge.distance
            ELSE 0.0
        END
    ;
    found_side = (
        CASE
            WHEN ST_Contains(
                ST_Buffer(
                    closest_edge.geom,
                    closest_edge.distance +1,
                    'side=left'
                ), _point
            ) THEN 'left'
            ELSE 'right'
        END
    );

    -- Build the JSON to return
    RETURN json_build_object(
        'road_code', found_road_code,
        'marker_code', found_marker_code,
        'abscissa', round(found_abscissa::numeric, 2),
        'cumulative', round(found_cumulative::numeric, 2),
        'offset', round(found_offset::numeric, 2),
        'side', found_side
    );

END;
$$;

COMMENT ON FUNCTION road_graph.get_reference_from_point(_point geometry, _road_code text, _use_cache boolean, _edge_id integer, _last_passage boolean) IS 'Calculate the references for the given point. The second parameter _road_code allows to narrow the search to the specified road.
Since this method is heavily used and the calculation is costly, we can pass a third parameter _use_cache which allows to use a pre-generated cache (to be build before using this function).

When the road passes several times at the closest distance from the point, for example at the node
where a road ends on itself, the first passage is used.
With a road code, the parameter _edge_id gives the edge of the road on which the point must be located,
and _last_passage allows to use the last passage on this edge, for example for the end of an edge ending on its start node.
';


-- get_edge_references
CREATE OR REPLACE FUNCTION road_graph.get_edge_references(_edge_id integer, _use_cache boolean DEFAULT false) RETURNS json
    LANGUAGE plpgsql
    AS $$
DECLARE
    edge record;
    start_references jsonb;
    end_references jsonb;
BEGIN
    -- Get edge
    SELECT INTO edge
        e.*, r.road_type
    FROM road_graph.edges AS e
    JOIN road_graph.roads AS r
        ON e.road_code = r.road_code
    WHERE e.id = _edge_id
    ;
    IF edge IS NULL THEN
        RETURN NULL::json;
    END IF;

    -- Check road code
    IF edge.road_code IS NULL THEN
        RETURN NULL::json;
    END IF;

    -- start point, located on the part of the road made by the edge:
    -- the road can pass twice at the same place, for example at the node where it ends on itself
    SELECT INTO start_references
        road_graph.get_reference_from_point(
            ST_StartPoint(edge.geom),
            edge.road_code,
            _use_cache,
            edge.id,
            False
        ) AS ref
    ;

    -- end point, located at the last passage on the part of the road made by the edge:
    -- the end point of an edge of a roundabout, or of a closed ring, can also be its start point
    SELECT INTO end_references
        road_graph.get_reference_from_point(
            ST_EndPoint(edge.geom),
            edge.road_code,
            _use_cache,
            edge.id,
            True
        ) AS ref
    ;

    -- Return calculated data
    RETURN json_build_object(
        'start_marker', (start_references->>'marker_code')::text::integer,
        'start_abscissa', (start_references->>'abscissa')::text::real,
        'start_cumulative', (start_references->>'cumulative')::text::real,
        'end_marker', (end_references->>'marker_code')::text::integer,
        'end_abscissa', (end_references->>'abscissa')::text::real,
        'end_cumulative', (end_references->>'cumulative')::text::real
    )
    ;

END;
$$;

COMMENT ON FUNCTION road_graph.get_edge_references(_edge_id integer, _use_cache boolean) IS 'Return the references of the given edge start and end point.
The points are located on the part of the road made by the edge: the end of the last edge of a road ending
on itself, or of a roundabout, gets the length of the road, and not the references of its first passage.
Could be used to UPDATE the edges of a road.
By default does not use road object cache store in a temporary table.
This behaviour can be overriden by setting _use_cache TO True;
';


-- get_line_extremity_reference(geometry, text, text, boolean)
CREATE OR REPLACE FUNCTION road_graph.get_line_extremity_reference(_line geometry, _road_code text, _extremity text DEFAULT 'start'::text, _use_cache boolean DEFAULT false) RETURNS jsonb
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
DECLARE
    line_part geometry;
    extremity_point geometry;
    inner_point geometry;
    inner_distance double precision;
    extremity_edge_id integer;
BEGIN
    IF _line IS NULL OR ST_IsEmpty(_line) THEN
        RETURN NULL;
    END IF;

    -- First part of the line for its start, last part for its end
    line_part = CASE
        WHEN _extremity = 'end' THEN ST_GeometryN(_line, ST_NumGeometries(_line))
        ELSE ST_GeometryN(_line, 1)
    END;
    extremity_point = CASE
        WHEN _extremity = 'end' THEN ST_EndPoint(line_part)
        ELSE ST_StartPoint(line_part)
    END;

    -- Without road, the road is found from the point
    IF _road_code IS NULL OR ST_Length(line_part) = 0 THEN
        RETURN road_graph.get_reference_from_point(extremity_point, _road_code, _use_cache);
    END IF;

    -- Point of the line close to the extremity (5 m away, or a quarter of the line length):
    -- the closest edge of the road from this point is the edge on which the extremity is located,
    -- when the road passes several times at the extremity, for example at the node where it ends on itself
    inner_distance = least(5, ST_Length(line_part) / 4);
    inner_point = ST_LineInterpolatePoint(
        line_part,
        CASE
            WHEN _extremity = 'end' THEN 1 - inner_distance / ST_Length(line_part)
            ELSE inner_distance / ST_Length(line_part)
        END
    );
    SELECT e.id
    INTO extremity_edge_id
    FROM road_graph.edges AS e
    WHERE e.road_code = _road_code
    AND ST_DWithin(e.geom, inner_point, 50)
    ORDER BY ST_Distance(e.geom, inner_point), e.id
    LIMIT 1
    ;

    -- The end of the line is located at the last passage on the edge (edge ending on its start node)
    RETURN road_graph.get_reference_from_point(
        extremity_point, _road_code, _use_cache,
        extremity_edge_id, _extremity = 'end'
    );
END;
$$;

COMMENT ON FUNCTION road_graph.get_line_extremity_reference(_line geometry, _road_code text, _extremity text, _use_cache boolean) IS 'Calculate the references of the start or the end of a line (_extremity: start or end).

The start of a multilinestring is the start of its first part, and its end is the end of its last part.
With a road code, the extremity is located on the edge of the road closest to the line near the extremity:
when the road passes several times at the extremity, for example at the node where a road ends on itself,
the references follow the line, and not the first passage of the road.

It returns the references as get_reference_from_point.
';


-- calculate_managed_object_references
CREATE OR REPLACE FUNCTION road_graph.calculate_managed_object_references() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $_$
DECLARE
    new_jsonb jsonb;
    sql_text text;
    managed_object record;
    point_references jsonb;
    start_references jsonb;
    end_references jsonb;
    middle_references jsonb;
    -- Point, or middle of the line, of the new geometry
    reference_point geometry;
    -- Road used to calculate the references: the road code of the feature, if not empty
    object_road_code text;
    -- Closest road to the reference point, and distances of the new and old reference points to the road
    closest_road_code text;
    new_distance double precision;
    old_distance double precision;
    drift_tolerance real;
    raise_notice text;
BEGIN
    -- Trigger disabled by session variable
    -- This variable can be set for example when merging the editing session schema
    -- The managed object would be updated and the trigger must not be run
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
    THEN
        RETURN NEW;
    END IF;
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');

    new_jsonb = to_jsonb(NEW);

    -- Check road_code values
    IF NOT new_jsonb ? 'road_code' THEN
        RAISE NOTICE 'The given feature does not have the mandatory column road_code !';
        RETURN NEW;
    END IF;

    -- Get info on the managed object table
    sql_text = format(
        $SQL$
        SELECT *
        FROM road_graph.managed_objects
        WHERE
            schema_name = %1$L
            AND table_name = %2$L
        LIMIT 1;
        $SQL$,
        TG_TABLE_SCHEMA,
        TG_TABLE_NAME
    );
    EXECUTE sql_text
    INTO managed_object
    ;
    IF managed_object IS NULL THEN
        RAISE NOTICE 'The table "%"."%" is not registered as managed object in the road graph system !', TG_TABLE_SCHEMA, TG_TABLE_NAME;
        RETURN NEW;
    END IF;

    -- Road of the feature, and its reference point: the point, or the middle of the line
    object_road_code = Nullif(trim(NEW.road_code), '');
    reference_point = road_graph.get_geometry_reference_point(NEW.geom);

    -- Road code kept by an update of the geometry, for example when it is a read-only field of the form:
    -- if the feature has drifted away from its road, the road code is replaced by the closest road.
    -- A road code changed by the update is always kept: it has been chosen by the user
    IF TG_OP = 'UPDATE' AND object_road_code IS NOT NULL AND reference_point IS NOT NULL THEN
        IF NEW.road_code IS NOT DISTINCT FROM OLD.road_code
            AND OLD.geom IS NOT NULL
            AND NEW.geom IS DISTINCT FROM OLD.geom
        THEN
            -- Closest road to the reference point, within 50 m like get_reference_from_point
            SELECT e.road_code
            INTO closest_road_code
            FROM road_graph.edges AS e
            WHERE ST_DWithin(e.geom, reference_point, 50)
            ORDER BY ST_Distance(e.geom, reference_point)
            LIMIT 1
            ;

            -- Distances of the new and old reference points to the road of the feature
            IF closest_road_code IS NOT NULL AND closest_road_code != object_road_code THEN
                drift_tolerance = road_graph.get_current_setting(
                    'road.graph.road.code.drift.tolerance', '10'
                )::real;
                SELECT
                    min(ST_Distance(e.geom, reference_point)),
                    min(ST_Distance(e.geom, road_graph.get_geometry_reference_point(OLD.geom)))
                INTO new_distance, old_distance
                FROM road_graph.edges AS e
                WHERE e.road_code = object_road_code
                ;

                -- Drift: the road is missing or more than 50 m away, as for get_reference_from_point,
                -- or the feature is farther from its road than before by more than the tolerance
                IF new_distance IS NULL
                    OR new_distance > 50
                    OR new_distance > Coalesce(old_distance, 0) + drift_tolerance
                THEN
                    IF raise_notice IN ('info', 'debug') THEN
                        RAISE NOTICE 'calculate_managed_object_references - road % replaced by % (distance % m, before % m)',
                            object_road_code, closest_road_code, round(new_distance::numeric, 2),
                            round(old_distance::numeric, 2)
                        ;
                    END IF;
                    object_road_code = closest_road_code;
                    NEW.road_code = closest_road_code;
                END IF;
            END IF;
        END IF;
    END IF;

    IF lower(managed_object.geometry_type) IN ('linestring', 'multilinestring')
    THEN
        -- LINESTRING
        -- References of the middle of the line: road of a line without road code, offset and side.
        -- The start of the line is often on an intersection, unlike its middle
        IF reference_point IS NOT NULL THEN
            middle_references = road_graph.get_reference_from_point(reference_point, object_road_code);
            IF object_road_code IS NULL THEN
                object_road_code = middle_references->>'road_code';
            END IF;
        END IF;

        -- Get the references of the start & end points, on the road of the line
        -- (start of the first part and end of the last part of a multilinestring),
        -- following the line where the road passes twice (road ending on itself)
        start_references = road_graph.get_line_extremity_reference(NEW.geom, object_road_code, 'start');
        end_references = road_graph.get_line_extremity_reference(NEW.geom, object_road_code, 'end');

        -- The references of the managed lines follow the road direction (start before end),
        -- like in the function update_table_references_from_geometries:
        -- invert start and end if the line is digitized in the opposite direction of the road
        IF (
            (start_references->>'marker_code')::integer,
            (start_references->>'abscissa')::real
        ) > (
            (end_references->>'marker_code')::integer,
            (end_references->>'abscissa')::real
        ) THEN
            SELECT end_references, start_references
            INTO start_references, end_references;
        END IF;

        -- Update the NEW object with the given references

        -- road_code - keep object road_code intact if it is not empty
        NEW.road_code =
        CASE
            WHEN Coalesce(NEW.road_code, '') != ''
                THEN NEW.road_code
            ELSE Coalesce(object_road_code, start_references->>'road_code')
        END;

        -- start_marker_code
        IF new_jsonb ? 'start_marker_code' THEN
            NEW.start_marker_code = (start_references->>'marker_code')::int;
        END IF;

        -- start_abscissa
        IF new_jsonb ? 'start_abscissa' THEN
            NEW.start_abscissa = (start_references->>'abscissa')::real;
        END IF;

        -- start_cumulative
        IF new_jsonb ? 'start_cumulative' THEN
            NEW.start_cumulative = (start_references->>'cumulative')::real;
        END IF;

        -- end_marker_code
        IF new_jsonb ? 'end_marker_code' THEN
            NEW.end_marker_code = (end_references->>'marker_code')::int;
        END IF;

        -- end_abscissa
        IF new_jsonb ? 'end_abscissa' THEN
            NEW.end_abscissa = (end_references->>'abscissa')::real;
        END IF;

        -- end_cumulative
        IF new_jsonb ? 'end_cumulative' THEN
            NEW.end_cumulative = (end_references->>'cumulative')::real;
        END IF;

        -- offset - at the middle of the line, else at its start
        IF new_jsonb ? 'offset' THEN
            NEW.offset = Coalesce(
                (middle_references->>'offset')::real,
                (start_references->>'offset')::real,
                0.0::real
            );
        END IF;

        -- side - at the middle of the line, else at its start
        IF new_jsonb ? 'side' THEN
            NEW.side = Coalesce(middle_references->>'side', start_references->>'side', 'right');
        END IF;
    ELSE
        -- POINT
        point_references = road_graph.get_reference_from_point(
            NEW.geom,
            object_road_code
        );

        -- Update the NEW object with the given references
        -- road_code - keep object road_code intact if it is not empty
        NEW.road_code =
        CASE
            WHEN Coalesce(NEW.road_code, '') != ''
                THEN NEW.road_code
            ELSE point_references->>'road_code'
        END;

        -- marker_code
        IF new_jsonb ? 'marker_code' THEN
            NEW.marker_code = (point_references->>'marker_code')::int;
        END IF;

        -- abscissa
        IF new_jsonb ? 'abscissa' THEN
            NEW.abscissa = (point_references->>'abscissa')::real;
        END IF;

        -- cumulative
        IF new_jsonb ? 'cumulative' THEN
            NEW.cumulative = (point_references->>'cumulative')::real;
        END IF;

        -- offset
        IF new_jsonb ? 'offset' THEN
            NEW.offset = Coalesce((point_references->>'offset')::real, 0.0::real);
        END IF;

        -- side
        IF new_jsonb ? 'side' THEN
            NEW.side = Coalesce(point_references->>'side', 'right');
        END IF;

    END IF;

    RETURN NEW;
END;
$_$;


-- FUNCTION calculate_managed_object_references()
COMMENT ON FUNCTION road_graph.calculate_managed_object_references() IS 'Trigger function allowing to update the references of an inserted or update managed object feature.

The references are calculated on the road of the feature, if its road code is not empty.
Otherwise, the road is the closest one to the point, or to the middle of the line:
the start of a line is often on an intersection, unlike its middle.

When the geometry is updated but not the road code, for example when the road code is a read-only field
of the form, the road code is replaced by the closest road if the feature has drifted away from its road:
the point, or the middle of the line, is closer to another road, and more than 50 m away from its road,
or farther from it than before by more than a tolerance. The tolerance is 10 m by default,
and can be changed with the session variable road.graph.road.code.drift.tolerance.
A road code changed by the update is always kept.

For a line, the start and end references follow the road direction (start before end),
even if the line is digitized in the opposite direction of the road.
The offset and the side of a line are calculated at its middle.';


-- merge_table_linestring_features
CREATE OR REPLACE FUNCTION road_graph.merge_table_linestring_features(_schema_name text, _table_name text, _feature_id_a integer, _feature_id_b integer) RETURNS json
    LANGUAGE plpgsql
    AS $_$
DECLARE
    primary_key_field text;
    geometry_column_data record;
    feature_a record;
    feature_b record;
    sql_text text;
    target_geometry geometry(MULTILINESTRING, 2154);
    table_cols text[];
    start_references jsonb;
    end_references jsonb;
    update_references_sql text;
    update_result record;
BEGIN
    -- Check the given feature ids
    IF Coalesce(_feature_id_a, 0) = Coalesce(_feature_id_b, 0) THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format('The given feature ids are equals: %L and %L', _feature_id_a, _feature_id_b)
        );
    END IF;

    -- Get the table primary key field
    sql_text = format(
        $SQL$
        SELECT a.attname
        FROM pg_index i
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        WHERE i.indrelid = '%1$I.%2$I'::regclass AND i.indisprimary
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO primary_key_field
    ;
    IF primary_key_field IS NULL THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format('The table %I.%I does not have a primary key !', _schema_name, _table_name)
        );
    END IF;

    -- Get geometry column name
    sql_text = format(
        $SQL$
        SELECT f_geometry_column AS geom_name, "type" AS geom_type
        FROM geometry_columns
        WHERE f_table_schema = '%1$s' AND f_table_name = '%2$s';
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO geometry_column_data
    ;
    IF geometry_column_data.geom_name IS NULL THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format('The table %I.%I does not have a geometry column !', _schema_name, _table_name)
        );
    END IF;

    -- Get both features
    -- feature A
    sql_text = format(
        $SQL$
            SELECT *
            FROM %1$I.%2$I
            WHERE %3$I = %4$s
            LIMIT 1
        $SQL$,
        _schema_name,
        _table_name,
        primary_key_field,
        _feature_id_a
    );
    EXECUTE sql_text
    INTO feature_a
    ;
    IF feature_a.geom IS NULL THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format('No object found with id = %L ', _feature_id_a)
        );
    END IF;

    -- Check road_code values
    IF NOT to_jsonb(feature_a) ? 'road_code' THEN
        RETURN json_build_object(
            'status', 'error',
            'message', 'The given feature does not have the mandatory column road_code !'
        );
    END IF;

    -- feature B
    sql_text = format(
        $SQL$
            SELECT *
            FROM %1$I.%2$I
            WHERE %3$I = %4$s
            LIMIT 1
        $SQL$,
        _schema_name,
        _table_name,
        primary_key_field,
        _feature_id_b
    );
    EXECUTE sql_text
    INTO feature_b
    ;
    IF feature_b.geom IS NULL THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format('No object found with id = %L ', _feature_id_b)
        );
    END IF;

    -- Prevent from merging if features does not share the same road_code
    IF Coalesce(feature_a.road_code, '') != Coalesce(feature_b.road_code, '') THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format(
                'The given features do not share the same road_code: %L VS %L',
                feature_a.road_code,
                feature_b.road_code
            )
        );
    END IF;

    -- Merge features: keep the feature A, chosen first by the user, with its field values,
    -- and add the geometry of the feature B, which is deleted

    -- Compute merged geometry
    -- The parts are ordered and oriented in the road direction
    target_geometry = road_graph.reorder_multilinestring_parts(
        ST_Multi(
            ST_Union(
                ST_GeomFromGeoJSON((to_json(feature_a))->>geometry_column_data.geom_name),
                ST_GeomFromGeoJSON((to_json(feature_b))->>geometry_column_data.geom_name)
            )
        ),
        feature_a.road_code
    );

    -- Get the table columns, to update the references if the table has the references fields
    sql_text = format(
        $SQL$
        SELECT array_agg(column_name::text) AS cols
        FROM information_schema.columns
        WHERE table_schema = '%1$s' AND table_name = '%2$s';
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO table_cols
    ;

    -- References of the merged geometry, in the road direction (start before end),
    -- set explicitly since the feature A only kept its own references,
    -- and the table may have no trigger calculating them
    update_references_sql = '';
    IF table_cols @> ARRAY['start_marker_code', 'start_abscissa', 'end_marker_code', 'end_abscissa']::text[] THEN
        start_references = road_graph.get_line_extremity_reference(
            target_geometry,
            Nullif(trim(feature_a.road_code), ''),
            'start'
        );
        end_references = road_graph.get_line_extremity_reference(
            target_geometry,
            Nullif(trim(feature_a.road_code), ''),
            'end'
        );
        -- Invert start and end if needed
        IF (
            (start_references->>'marker_code')::integer,
            (start_references->>'abscissa')::real
        ) > (
            (end_references->>'marker_code')::integer,
            (end_references->>'abscissa')::real
        ) THEN
            SELECT end_references, start_references
            INTO start_references, end_references;
        END IF;
        update_references_sql = format(
            ', start_marker_code = %1$L::integer, start_abscissa = %2$L::real'
            ', end_marker_code = %3$L::integer, end_abscissa = %4$L::real',
            start_references->>'marker_code',
            start_references->>'abscissa',
            end_references->>'marker_code',
            end_references->>'abscissa'
        );
        -- Cumulative distances if the table has these fields
        IF 'start_cumulative' = ANY(table_cols) THEN
            update_references_sql = concat(
                update_references_sql,
                format(', start_cumulative = %1$L::real', start_references->>'cumulative')
            );
        END IF;
        IF 'end_cumulative' = ANY(table_cols) THEN
            update_references_sql = concat(
                update_references_sql,
                format(', end_cumulative = %1$L::real', end_references->>'cumulative')
            );
        END IF;
    END IF;

    -- Disable the trigger updating the lines linked to the feature A:
    -- the merged line covers the feature B, and its other linked lines must not be modified
    PERFORM set_config('road.graph.disable.linked.geometries', '1', true);

    -- Delete the feature B and update the feature A in the same request
    sql_text = format(
        $SQL$
            WITH del AS (
                DELETE FROM %1$I.%2$I
                WHERE %3$I = %4$s
                RETURNING *
            ),
            up AS (
                UPDATE %1$I.%2$I
                SET %5$I = ST_GeomFromGeoJSON('%6$s')%8$s
                WHERE %3$I = %7$s
                RETURNING *
            )
            SELECT *
            FROM up
        $SQL$,
        _schema_name,
        _table_name,
        primary_key_field,
        _feature_id_b,
        geometry_column_data.geom_name,
        ST_AsGeoJSON(target_geometry),
        _feature_id_a,
        update_references_sql
    );
    EXECUTE sql_text
    INTO update_result
    ;

    -- Re-enable the trigger updating the linked lines
    PERFORM set_config('road.graph.disable.linked.geometries', '0', true);

    RETURN json_build_object(
        'status', 'success',
        'message', 'The two features have been successfully merged.'
    );

END;
$_$;


-- FUNCTION merge_table_linestring_features(_schema_name text, _table_name text, _feature_id_a integer, _feature_id_b integer)
COMMENT ON FUNCTION road_graph.merge_table_linestring_features(_schema_name text, _table_name text, _feature_id_a integer, _feature_id_b integer) IS 'Merge two linestring features of the same table.

The feature A, chosen first by the user, is kept with its field values
and gets the merged geometry, in the road direction. The feature B is deleted.

If the table has the references fields, the references of the feature A
(and its cumulative distances if the fields exist) are calculated from the merged geometry, in the road direction.

The lines connected to the features are not modified by the trigger trg_update_managed_object_linked_geometries.

It returns a JSON object with the keys status (success or error) and message.';


-- split_table_linestring_feature_by_point
CREATE OR REPLACE FUNCTION road_graph.split_table_linestring_feature_by_point(_schema_name text, _table_name text, _feature_id integer, _point geometry) RETURNS json
    LANGUAGE plpgsql
    AS $_$
DECLARE
    primary_key_field text;
    geometry_column_data record;
    feature record;
    feature_geom geometry;
    source_fields text;
    closest_point geometry(point, 2154);
    closest_point_references jsonb;
    feature_start_point geometry(point, 2154);
    feature_end_point geometry(point, 2154);
    start_references jsonb;
    end_references jsonb;
    geom_1 geometry;
    geom_2 geometry;
    sql_text text;
    update_result record;
    insert_result record;
    table_cols text[];
    has_references boolean;
    update_references_sql text;
    insert_references_fields text;
    insert_references_values text;
    is_reversed boolean;
    v_sqlstate text;
    v_message text;
    v_context text;
BEGIN

    -- Get the table primary key field
    sql_text = format(
        $SQL$
        SELECT a.attname
        FROM pg_index i
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        WHERE i.indrelid = '%1$I.%2$I'::regclass AND i.indisprimary
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO primary_key_field
    ;
    IF primary_key_field IS NULL THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format('The table %I.%I does not have a primary key !', _schema_name, _table_name)
        );
    END IF;

    -- Get geometry column name
    sql_text = format(
        $SQL$
        SELECT f_geometry_column AS geom_name, "type" AS geom_type
        FROM geometry_columns
        WHERE f_table_schema = '%1$s' AND f_table_name = '%2$s';
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO geometry_column_data
    ;
    IF geometry_column_data.geom_name IS NULL THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format('The table %I.%I does not have a geometry column !', _schema_name, _table_name)
        );
    END IF;

    -- Check if the table has the references fields of the managed objects
    sql_text = format(
        $SQL$
        SELECT array_agg(column_name::text) AS cols
        FROM information_schema.columns
        WHERE table_schema = '%1$s' AND table_name = '%2$s';
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO table_cols
    ;
    has_references = Coalesce(
        table_cols @> ARRAY['start_marker_code', 'start_abscissa', 'end_marker_code', 'end_abscissa']::text[],
        False
    );

    -- Get feature
    sql_text = format(
        $SQL$
            SELECT *
            FROM %1$I.%2$I
            WHERE %3$I = %4$s
            LIMIT 1
        $SQL$,
        _schema_name,
        _table_name,
        primary_key_field,
        _feature_id
    );
    EXECUTE sql_text
    INTO feature
    ;
    IF feature.geom IS NULL THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format('No feature could be found with %L = %L ', primary_key_field, _feature_id)
        );
    END IF;

    -- Check road_code
    IF nullif(trim(to_jsonb(feature)->>'road_code'), '') IS NULL THEN
        RETURN json_build_object(
            'status', 'error',
            'message', 'The given feature does not have a valid road code !'
        );
    END IF;

    -- Prevent splitting if the point is not close enough to the given feature
    IF ST_Distance(feature.geom, _point) > 5 THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format('The point is not close enough to the feature (distance %L > 5m)', ST_Distance(feature.geom, _point)::int)
        );
    END IF;

    -- Get feature start and end point
    feature_start_point = CASE
        WHEN lower(GeometryType(feature.geom)) = 'linestring'
            THEN ST_StartPoint(feature.geom)
        -- hopefully the last part is really the end part of the multilinestring
        ELSE ST_StartPoint(ST_GeometryN(feature.geom, 1))
    END;
    feature_end_point = CASE
        WHEN lower(GeometryType(feature.geom)) = 'linestring'
            THEN ST_EndPoint(feature.geom)
        -- hopefully the last part is really the end part of the multilinestring
        ELSE ST_EndPoint(ST_GeometryN(feature.geom, ST_NumGeometries(feature.geom)))
    END;

    -- Check position of the cutting point agains these start & end points
    closest_point = ST_ClosestPoint(
        feature.geom,
        _point
    );
    IF ST_DWithin(closest_point, feature_start_point, 1.0) THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format(
                'The given point is too close to the start point of the given feature (%L m).',
                Round(ST_Distance(closest_point, feature_start_point)::numeric, 1)
            )
        );
    END IF;
    IF ST_DWithin(closest_point, feature_end_point, 1.0) THEN
        RETURN json_build_object(
            'status', 'error',
            'message', format(
                'The given point is too close to the end point of the given feature (%L m).',
                Round(ST_Distance(closest_point, feature_end_point)::numeric, 1)
            )
        );
    END IF;

    -- Get the references of the closet point, start, end points
    start_references = road_graph.get_line_extremity_reference(
        feature.geom,
        Nullif(
            trim(to_jsonb(feature)->>'road_code'),
            ''
        ),
        'start'
    );
    end_references = road_graph.get_line_extremity_reference(
        feature.geom,
        Nullif(
            trim(to_jsonb(feature)->>'road_code'),
            ''
        ),
        'end'
    );
    closest_point_references = road_graph.get_reference_from_point(
        closest_point,
        Nullif(
            trim(to_jsonb(feature)->>'road_code'),
            ''
        )
    );

    -- The references of the managed lines follow the road direction (start before end),
    -- like in the functions update_table_references_from_geometries and get_road_substring_from_references.
    -- If the feature is digitized in the opposite direction of the road,
    -- its start and end references are swapped: the two new geometries follow the road direction
    is_reversed = (
        (start_references->>'marker_code')::integer,
        (start_references->>'abscissa')::real
    ) > (
        (end_references->>'marker_code')::integer,
        (end_references->>'abscissa')::real
    );
    IF is_reversed THEN
        SELECT end_references, start_references
        INTO start_references, end_references;
    END IF;

    -- Build the new geometries, in the road direction
    -- geom_1: from the start references to the cut point
    -- geom_2: from the cut point to the end references
    geom_1 = ((road_graph.get_road_substring_from_references(
        to_jsonb(feature)->>'road_code',
        (start_references->>'marker_code')::integer, (start_references->>'abscissa')::real,
        (closest_point_references->>'marker_code')::integer, (closest_point_references->>'abscissa')::real,
        (start_references->>'offset')::real, start_references->>'side'
    ))->>'geom')::geometry(MultiLinestring, 2154);
    geom_2 = ((road_graph.get_road_substring_from_references(
        to_jsonb(feature)->>'road_code',
        (closest_point_references->>'marker_code')::integer, (closest_point_references->>'abscissa')::real,
        (end_references->>'marker_code')::integer, (end_references->>'abscissa')::real,
        (start_references->>'offset')::real, start_references->>'side'
    ))->>'geom')::geometry(MultiLinestring, 2154);

    -- Transform geometries into multigeometries if needed
    IF geometry_column_data.geom_type ILIKE 'multi%' THEN
        geom_1 = ST_Multi(geom_1);
        geom_2 = ST_Multi(geom_2);
    END IF;

    -- References of the two features, set explicitly instead of keeping the stored values,
    -- which could be in the opposite order or not correspond to the geometry:
    -- the feature goes from the start references to the cut point,
    -- and the new feature goes from the cut point to the end references.
    -- The cumulative distances are also set if the table has these fields
    update_references_sql = '';
    insert_references_fields = '';
    insert_references_values = '';
    IF has_references THEN
        update_references_sql = format(
            ', start_marker_code = %1$L::integer, start_abscissa = %2$L::real'
            ', end_marker_code = %3$L::integer, end_abscissa = %4$L::real',
            start_references->>'marker_code',
            start_references->>'abscissa',
            closest_point_references->>'marker_code',
            closest_point_references->>'abscissa'
        );
        insert_references_fields = ', start_marker_code, start_abscissa, end_marker_code, end_abscissa';
        insert_references_values = format(
            ', %1$L::integer, %2$L::real, %3$L::integer, %4$L::real',
            closest_point_references->>'marker_code',
            closest_point_references->>'abscissa',
            end_references->>'marker_code',
            end_references->>'abscissa'
        );
        IF 'start_cumulative' = ANY(table_cols) THEN
            update_references_sql = concat(
                update_references_sql,
                format(', start_cumulative = %1$L::real', start_references->>'cumulative')
            );
            insert_references_fields = concat(insert_references_fields, ', start_cumulative');
            insert_references_values = concat(
                insert_references_values,
                format(', %1$L::real', closest_point_references->>'cumulative')
            );
        END IF;
        IF 'end_cumulative' = ANY(table_cols) THEN
            update_references_sql = concat(
                update_references_sql,
                format(', end_cumulative = %1$L::real', closest_point_references->>'cumulative')
            );
            insert_references_fields = concat(insert_references_fields, ', end_cumulative');
            insert_references_values = concat(
                insert_references_values,
                format(', %1$L::real', end_references->>'cumulative')
            );
        END IF;
    END IF;

    -- Disable the trigger updating the linked lines: the line following the feature
    -- must not be moved to the cut point, since the new feature is inserted between them
    PERFORM set_config('road.graph.disable.linked.geometries', '1', true);

    -- Update the feature and insert the new one
    -- Use a try/catch to avoid doing half the job
    BEGIN
        -- Update the feature with the new geometry
        sql_text = format(
            $SQL$
                WITH up AS (
                    UPDATE %1$I.%2$I
                    SET %3$I = ST_GeomFromGeoJSON('%4$s')%7$s
                    WHERE True
                    AND %5$I = %6$s
                    RETURNING *
                )
                SELECT *
                FROM up
            $SQL$,
            _schema_name,
            _table_name,
            geometry_column_data.geom_name,
            ST_AsGeoJSON(geom_1),
            primary_key_field,
            (to_jsonb(feature))->>primary_key_field,
            update_references_sql
        );
        EXECUTE sql_text
        INTO update_result
        ;

        -- Get the object fields minus the PK, geometry column, start_cumulative
        -- and the references, set explicitly
        WITH fields AS (
            SELECT json_object_keys(to_json(feature.*)) AS field
        )
        SELECT concat ('"', string_agg(field, '", "'), '"')
        INTO source_fields
        FROM fields
        WHERE field NOT IN (
            primary_key_field,
            geometry_column_data.geom_name,
            'start_marker', 'start_abscissa', 'start_cumulative',
            'uid', 'longueur'
        )
        AND NOT (has_references AND field IN ('start_marker_code', 'end_marker_code', 'end_abscissa', 'end_cumulative'))
        ;

        -- Create the new feature
        sql_text = format(
            $SQL$
                INSERT INTO %1$I.%2$I (
                        -- geometry
                        %3$I,
                        -- fields
                        %4$s
                        -- start references
                        %8$s
                )
                WITH source AS (
                    SELECT s.*
                    FROM %1$I.%2$I AS s
                    WHERE %6$I = %7$L
                    LIMIT 1
                )
                SELECT
                    -- geometry
                    ST_GeomFromGeoJSON('%5$s'),
                    -- fields
                    %4$s
                    -- start references
                    %9$s
                FROM source
                RETURNING *
            $SQL$,
            _schema_name,
            _table_name,
            geometry_column_data.geom_name,
            source_fields,
            ST_AsGeoJSON(geom_2),
            primary_key_field,
            (to_jsonb(feature))->>primary_key_field,
            insert_references_fields,
            insert_references_values
        );
        EXECUTE sql_text
        INTO insert_result
        ;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS
            v_sqlstate = returned_sqlstate,
            v_message = message_text,
            v_context = pg_exception_context
        ;
        -- Re-enable the trigger updating the linked lines
        PERFORM set_config('road.graph.disable.linked.geometries', '0', true);
        RETURN json_build_object(
            'status', 'error',
            'message', format('Error while splitting the feature: %s', v_sqlstate || ' - ' || v_message)
        );
    END;

    -- Re-enable the trigger updating the linked lines
    PERFORM set_config('road.graph.disable.linked.geometries', '0', true);

    RETURN json_build_object(
        'status', 'success',
        'message', 'The given feature has been successfully splitted by the given point.'
    );

END;
$_$;


-- FUNCTION split_table_linestring_feature_by_point(_schema_name text, _table_name text, _feature_id integer, _point geometry)
COMMENT ON FUNCTION road_graph.split_table_linestring_feature_by_point(_schema_name text, _table_name text, _feature_id integer, _point geometry) IS 'Splits a table linestring feature by a given point.

The two new geometries follow the road direction, even if the feature is digitized in the opposite direction,
like the geometries calculated from the references.
The feature keeps the first part in the road direction, and a new feature is created with the second part.

If the table has the fields start_marker_code, start_abscissa, end_marker_code and end_abscissa,
the references of the two features are calculated in the road direction (start before end):
the references of the cut point become the end references of the feature and the start references of the new feature.
The fields start_cumulative and end_cumulative are also set if they exist.

The lines connected to the feature are not modified by the trigger trg_update_managed_object_linked_geometries.';


-- update_table_references_from_geometries
CREATE OR REPLACE FUNCTION road_graph.update_table_references_from_geometries(_schema_name text, _table_name text, _road_codes text[], _update_offset_and_side boolean DEFAULT true, _impacts jsonb DEFAULT NULL::jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $_$
DECLARE
    road_code text;
    update_count integer;
    sql_text text;
    table_exists boolean;
    primary_key_field text;
    geometry_column text;
    needed_fields text[];
    managed_object record;
    table_cols text[];
    updated_stats record;
    cached_road_codes text[];
    cached_road_code text;
    impacts_filter text;
BEGIN

    -- Get info on the managed object table
    sql_text = format(
        $SQL$
        SELECT *
        FROM road_graph.managed_objects
        WHERE
            schema_name = '%1$s'
            AND table_name = '%2$s'
        LIMIT 1;
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO managed_object
    ;
    IF managed_object IS NULL THEN
        RAISE NOTICE 'The table "%"."%" is not registered as managed object in the road graph system !', _schema_name, _table_name;
        RETURN NULL;
    END IF;

    -- Check if the table exists in the database
    sql_text = format(
        $SQL$
        SELECT to_regclass('%1$I.%2$I') IS NOT NULL AS exists
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO table_exists
    ;
    IF NOT table_exists THEN
        RAISE NOTICE 'The table "%"."%" does not exist in the database !', _schema_name, _table_name;
        RETURN NULL;
    END IF;

    -- Get the table primary key field
    sql_text = format(
        $SQL$
        SELECT a.attname
        FROM pg_index i
        JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        WHERE i.indrelid = '%1$I.%2$I'::regclass AND i.indisprimary
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO primary_key_field
    ;
    IF primary_key_field IS NULL THEN
        RAISE NOTICE 'The table "%"."%" does not have a primary key !', _schema_name, _table_name;
        RETURN NULL;
    END IF;

    -- Get geometry column name
    sql_text = format(
        $SQL$
        SELECT f_geometry_column
        FROM geometry_columns
        WHERE f_table_schema = '%1$s' AND f_table_name = '%2$s';
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO geometry_column
    ;
    IF geometry_column IS NULL THEN
        RAISE NOTICE 'The table "%"."%" does not have a geometry column !', _schema_name, _table_name;
        RETURN NULL;
    END IF;

    -- Check the table contains the needed fields based on the geometry type of the managed object
    sql_text = format(
        $SQL$
        SELECT array_agg(column_name) AS cols
        FROM information_schema.columns
        WHERE table_schema = '%1$s' AND table_name = '%2$s';
        $SQL$,
        _schema_name,
        _table_name
    );
    EXECUTE sql_text
    INTO table_cols
    ;
    -- For point geometry type, we need road_code, marker_code and abscissa fields
    needed_fields = ARRAY[
        'road_code', 'marker_code', 'abscissa'
    ]::text[];
    -- For line geometry type, we also need start_marker_code, start_abscissa, end_marker_code and end_abscissa fields
    IF lower(managed_object.geometry_type) IN ('linestring', 'multilinestring')
    THEN
        needed_fields = ARRAY[
            'road_code',
            'start_marker_code', 'start_abscissa',
            'end_marker_code', 'end_abscissa'
        ]::text[];
    END IF;
    IF NOT (table_cols @> needed_fields)
        THEN
            RAISE NOTICE 'The table "%"."%" does not contain the necessary fields to update references from geometries !', _schema_name, _table_name;
            RETURN NULL;
    END IF;

    -- Filter the objects which may be impacted by the modifications of the road graph, if given
    impacts_filter = CASE
        WHEN _impacts IS NULL THEN 'TRUE'
        ELSE road_graph.get_managed_objects_impacts_filter(managed_object.geometry_type, table_cols, geometry_column)
    END;

    -- Build the road cache for the roads of the objects to update
    -- It is always built again here, even if it already exists for a road,
    -- since the road graph could have been modified since its last build in the same transaction
    sql_text = format(
        $SQL$
        SELECT array_agg(DISTINCT trim(mo.road_code)::text)
        FROM %1$I.%2$I AS mo
        WHERE Coalesce(trim(mo.road_code), '') != ''
        AND (
            mo.road_code::text = ANY(string_to_array('%3$s', ',')::text[])
            OR '%3$s' = ''
        )
        $SQL$,
        _schema_name,
        _table_name,
        Coalesce(array_to_string(_road_codes::text[], ','), '')
    );
    EXECUTE sql_text
    INTO cached_road_codes
    ;
    FOREACH cached_road_code IN ARRAY Coalesce(cached_road_codes, ARRAY[]::text[]) LOOP
        PERFORM road_graph.build_road_cached_objects(cached_road_code);
    END LOOP;

    -- Get road information


    -- Update references based on geometries
    -- and geometry type of the managed object
    -- We filter the objects to update based on the given road codes
    IF lower(managed_object.geometry_type) = 'point' THEN
        sql_text = format(
            $SQL$
                WITH
                objects AS (
                    SELECT
                        mo.%1$I AS id,
                        trim(mo.road_code)::text AS road_code,
                        mo.%9$I AS geom
                    FROM
                        %2$I.%3$I AS mo
                    WHERE (
                        mo.road_code::text = ANY(string_to_array('%4$s', ',')::text[])
                        OR '%4$s' = ''
                    )
                    AND (%10$s)
                ),
                refs AS (
                    SELECT
                        o.id,
                        road_graph.get_reference_from_point(
                            o.geom,
                            -- We need to pass the road code to force the calculation to keep references for this road
                            o.road_code::text,
                            -- NULL::text,
                            -- Use the road cache built before
                            TRUE
                        ) AS ref
                    FROM objects AS o
                ),
                run_update AS (
                    UPDATE %2$I.%3$I AS mo
                    SET
                        -- Do no change the road code if no references have been found
                        -- for the given road (meaning the object is too far)
                        road_code =
                        CASE
                            -- keep object road_code intact if it is not empty
                            WHEN Coalesce(mo.road_code, '') != '' THEN mo.road_code
                            ELSE r.ref->>'road_code'
                        END,
                        -- cumulative if present
                        %5$s
                        -- offset if present and if _update_offset_and_side is True
                        %6$s
                        -- side if present and if _update_offset_and_side is True
                        %7$s
                        -- marker code and abscissa put here to avoid errors with commas
                        marker_code = (r.ref->>'marker_code')::integer,
                        abscissa = (r.ref->>'abscissa')::real
                    FROM refs AS r
                    WHERE TRUE
                    AND mo.%1$I = r.id
                    --AND r.ref->'road_code' != 'null'::jsonb
                    AND (%8$s)
                    RETURNING mo.*
                )
                SELECT
                    count(r.*) AS nb,
                    array_agg(r.%1$I ORDER BY r.%1$I) AS last_updated_objects_ids
                FROM run_update AS r
            $SQL$,
            primary_key_field,
            _schema_name,
            _table_name,
            Coalesce(array_to_string(_road_codes::text[], ','), ''),
            -- 5 / add update for cumulative if the columns exists in the target table
            CASE WHEN 'cumulative' = ANY(table_cols) THEN $STR$cumulative = (r.ref->>'cumulative')::real, $STR$ ELSE '' END,
            -- 6 / add update for offset if the columns exists in the target table
            CASE
                WHEN 'offset' = ANY(table_cols) AND _update_offset_and_side IS True
                    THEN $STR$"offset" = Coalesce((r.ref->>'offset')::real, 0.0::real), $STR$
                ELSE ''
            END,
            -- 7 / add update for side if the columns exists in the target table
            CASE
                WHEN 'side' = ANY(table_cols) AND _update_offset_and_side IS True
                    THEN $STR$side = Coalesce((r.ref->>'side')::text, 'right'), $STR$
                ELSE ''
            END,
            -- 8 / Detect if we need to update or not
            -- A difference of 1 cm of the abscissa or cumulative is ignored: calculating the geometry from the references,
            -- then the references from this geometry rounded to 1 cm, can give a difference of 1 cm.
            -- Without this tolerance, the lines of the update policy geometry were shortened by 1 cm at each update
            concat(
                $STR$
                (
                    ( Coalesce(mo.road_code, '') != '' AND coalesce((r.ref->>'road_code'), '') = '' )
                    OR
                    ( Coalesce(mo.road_code, '') = '' AND coalesce((r.ref->>'road_code'), '') != '' )
                )
                OR (r.ref->>'marker_code')::integer != Coalesce(mo.marker_code, -1)::integer
                OR abs((r.ref->>'abscissa')::real - Coalesce(mo.abscissa, -1)::real) > 0.015
                $STR$,
                CASE WHEN 'cumulative' = ANY(table_cols)
                    THEN $STR$ OR abs((r.ref->>'cumulative')::real - Coalesce(mo.cumulative, -1)::real) > 0.015 $STR$ ELSE ''
                END,
                CASE
                    WHEN 'offset' = ANY(table_cols) AND _update_offset_and_side IS True
                        THEN $STR$ OR Coalesce((r.ref->>'offset')::real, 0.0::real) != Coalesce(mo.offset, 0.0)::real $STR$
                    ELSE ''
                END,
                CASE
                    WHEN 'side' = ANY(table_cols) AND _update_offset_and_side IS True
                        THEN $STR$ OR Coalesce((r.ref->>'side')::text, 'right') != Coalesce(mo.side, 'right')::text $STR$
                    ELSE ''
                END
            ),
            -- 9 / geometry_column
            geometry_column,
            -- 10 / filter of the impacted objects
            impacts_filter
        );

    ELSIF lower(managed_object.geometry_type) IN ('linestring', 'multilinestring') THEN
        sql_text = format(
            $SQL$
                WITH
                objects AS (
                    SELECT
                        mo.%1$I AS id,
                        trim(mo.road_code)::text AS road_code,
                        mo.%10$I AS geom
                    FROM
                        %2$I.%3$I AS mo
                    WHERE (
                        mo.road_code::text = ANY(string_to_array('%4$s', ',')::text[])
                        OR '%4$s' = ''
                    )
                    AND (%11$s)
                ),
                road_info AS (
                    SELECT r.road_code, r.road_type,
                        min(e.start_marker) AS min_code,
                        max(e.end_marker) AS max_code,
                        min(e.start_cumulative) AS min_cumulative,
                        max(e.end_cumulative) AS max_cumulative,
                        min(e.start_abscissa) AS min_abscissa,
                        max(e.end_abscissa) AS max_abscissa
                    FROM road_graph.edges AS e
                    JOIN road_graph.roads AS r
                        USING (road_code)
                    WHERE e.road_code IN (
                        SELECT DISTINCT o.road_code
                        FROM objects AS o
                    )
                    GROUP BY r.road_code, r.road_type
                ),
                refs AS (
                    SELECT
                        o.id, o.road_code,
                        -- Start of the first part and end of the last part of a multilinestring,
                        -- following the line where the road passes twice (road ending on itself)
                        road_graph.get_line_extremity_reference(
                            o.geom,
                            -- We need to pass the road code to force the calculation to keep references for this road
                            o.road_code,
                            'start',
                            -- Use the road cache built before
                            TRUE
                        ) AS start_ref,
                        road_graph.get_line_extremity_reference(
                            o.geom,
                            o.road_code,
                            'end',
                            TRUE
                        ) AS end_ref
                    FROM objects AS o
                ),
                processed_refs AS (
                    SELECT
                        r.id,
                        r.road_code,
                        -- start_ref
                        CASE
                            -- For roundabout, if the start and end values are equal
                            -- use 0+0 for start & 0+max_cumulative for end
                            WHEN i.road_type = 'roundabout'
                            AND Coalesce((r.start_ref->>'abscissa')::real, 0) = Coalesce((r.end_ref->>'abscissa')::real, 0)
                                THEN jsonb_build_object(
                                    'road_code', r.start_ref->>'road_code',
                                    'marker_code', 0,
                                    'abscissa', 0.0,
                                    'cumulative', 0.0,
                                    'offset', r.start_ref->>'offset',
                                    'side', r.start_ref->'side'
                                )
                            -- for other roads, invert start and end if start < end
                            WHEN
                            Coalesce((r.start_ref->>'marker_code')::int * 10000 + (r.start_ref->>'abscissa')::real, 0)
                            >
                            Coalesce((r.end_ref->>'marker_code')::int * 10000 + (r.end_ref->>'abscissa')::real, 0)
                                THEN end_ref
                            ELSE r.start_ref
                        END AS start_ref,
                        -- end_ref
                        CASE
                            -- For roundabout, if the start and end values are equal
                            -- use 0+0 for start & 0+max_cumulative for end
                            WHEN i.road_type = 'roundabout'
                            AND Coalesce((r.start_ref->>'abscissa')::real, 0) = Coalesce((r.end_ref->>'abscissa')::real, 0)
                                THEN jsonb_build_object(
                                    'road_code', r.end_ref->>'road_code',
                                    'marker_code', 0,
                                    'abscissa', i.max_abscissa,
                                    'cumulative', i.max_cumulative,
                                    'offset', r.end_ref->>'offset',
                                    'side', r.end_ref->'side'
                                )
                            -- for other roads, invert start and end if start < end
                            WHEN
                            Coalesce((r.start_ref->>'marker_code')::int * 10000 + (r.start_ref->>'abscissa')::real, 0)
                            >
                            Coalesce((r.end_ref->>'marker_code')::int * 10000 + (r.end_ref->>'abscissa')::real, 0)
                                THEN start_ref
                            ELSE r.end_ref
                        END AS end_ref
                    FROM refs AS r
                    JOIN road_info AS i
                        USING (road_code)
                ),
                run_update AS (
                    UPDATE %2$I.%3$I AS mo
                    SET
                        -- Do no change the road code if no references have been found
                        -- for the given road (meaning the object is too far)
                        road_code =
                        CASE
                            -- keep object road_code intact if it is not empty
                            WHEN Coalesce(mo.road_code, '') != '' THEN mo.road_code
                            ELSE r.start_ref->>'road_code'
                        END,

                        -- start_cumulative if present
                        %5$s
                        -- offset if present
                        %6$s
                        -- side if present
                        %7$s
                        -- end_cumulative if present
                        %8$s
                        -- marker code and abscissa put here to avoid errors with commas
                        start_marker_code = (r.start_ref->>'marker_code')::integer,
                        start_abscissa = (r.start_ref->>'abscissa')::real,
                        end_marker_code = (r.end_ref->>'marker_code')::integer,
                        end_abscissa = (r.end_ref->>'abscissa')::real
                    FROM processed_refs AS r
                    WHERE TRUE
                    AND mo.%1$I = r.id
                    -- Do not UPDATE if no changes must be made (values already are the same)
                    AND (%9$s)
                    RETURNING mo.*
                )
                SELECT
                    count(r.*) AS nb,
                    array_agg(r.%1$I ORDER BY r.%1$I) AS last_updated_objects_ids
                FROM run_update AS r
            $SQL$,
            primary_key_field,
            _schema_name,
            _table_name,
            Coalesce(array_to_string(_road_codes::text[], ','), ''),
            -- 5 / add update for cumulative if the columns exists in the target table
            CASE WHEN 'start_cumulative' = ANY(table_cols) THEN $STR$"start_cumulative" = (r.start_ref->>'cumulative')::real, $STR$ ELSE '' END,
            -- 6 / add update for offset if the columns exists in the target table
            CASE
                WHEN 'offset' = ANY(table_cols) AND _update_offset_and_side IS True
                    THEN $STR$"offset" = Coalesce((r.start_ref->>'offset')::real, 0.0::real), $STR$
                ELSE ''
            END,
            -- 7 / add update for side if the columns exists in the target table
            CASE
                WHEN 'side' = ANY(table_cols) AND _update_offset_and_side IS True
                    THEN $STR$"side" = Coalesce((r.start_ref->>'side')::text, 'right'::text), $STR$
                ELSE ''
            END,
            -- 8 / add update for cumulative if the columns exists in the target table
            CASE WHEN 'end_cumulative' = ANY(table_cols) THEN $STR$"end_cumulative" = (r.end_ref->>'cumulative')::real, $STR$ ELSE '' END,
            -- 9 / Detect if we need to update or not
            -- A difference of 1 cm of the abscissa or cumulative is ignored: calculating the geometry from the references,
            -- then the references from this geometry rounded to 1 cm, can give a difference of 1 cm.
            -- Without this tolerance, the lines of the update policy geometry were shortened by 1 cm at each update
            concat(
                $STR$
                (
                    ( Coalesce(mo.road_code, '') != '' AND coalesce((r.start_ref->>'road_code'), '') = '' )
                    OR
                    ( Coalesce(mo.road_code, '') = '' AND coalesce((r.start_ref->>'road_code'), '') != '' )
                )
                OR (r.start_ref->>'marker_code')::integer != Coalesce(mo.start_marker_code, -1)::integer
                OR abs((r.start_ref->>'abscissa')::real - Coalesce(mo.start_abscissa, -1)::real) > 0.015
                OR (r.end_ref->>'marker_code')::integer != Coalesce(mo.end_marker_code, -1)::integer
                OR abs((r.end_ref->>'abscissa')::real - Coalesce(mo.end_abscissa, -1)::real) > 0.015
                $STR$,
                CASE WHEN 'start_cumulative' = ANY(table_cols)
                    THEN $STR$ OR abs((r.start_ref->>'cumulative')::real - Coalesce(mo.start_cumulative, -1)::real) > 0.015 $STR$ ELSE ''
                END,
                CASE
                    WHEN 'offset' = ANY(table_cols) AND _update_offset_and_side IS True
                        THEN $STR$ OR Coalesce((r.start_ref->>'offset')::real, 0.0::real) != Coalesce(mo.offset, 0.0)::real $STR$
                    ELSE ''
                END,
                CASE
                    WHEN 'side' = ANY(table_cols) AND _update_offset_and_side IS True
                        THEN $STR$ OR Coalesce((r.start_ref->>'side')::text, 'right') != Coalesce(mo.side, 'right')::text $STR$
                    ELSE ''
                END,
                CASE WHEN 'end_cumulative' = ANY(table_cols)
                    THEN $STR$ OR abs((r.end_ref->>'cumulative')::real - Coalesce(mo.end_cumulative, -1)::real) > 0.015 $STR$ ELSE ''
                END
            ),
            -- 10 / geometry_column
            geometry_column,
            -- 11 / filter of the impacted objects
            impacts_filter
        );
    END IF;

    RAISE NOTICE 'sql = %', sql_text;
    EXECUTE sql_text
    INTO updated_stats
    USING _impacts;

    RETURN to_jsonb(updated_stats);

END;
$_$;


-- FUNCTION update_table_references_from_geometries(_schema_name text, _table_name text, _road_codes text[], _update_offset_and_side boolean, _impacts jsonb)
COMMENT ON FUNCTION road_graph.update_table_references_from_geometries(_schema_name text, _table_name text, _road_codes text[], _update_offset_and_side boolean, _impacts jsonb) IS 'Update the given table references based on the geometries. This function needs the table to be listed in the table road_graph.managed_objects.
The given columns must exists:
* for points: road_code, marker_code, abscissa. Optional columns: offset & side,
* road_code, start_marker_code, start_abscissa, end_marker_code, end_abscissa. Optional columns: start_cumulative, end_cumulative, offset & side

The parameter _update_offset_and_side allows to not update the offset and side columns of the target table.
It is useful when used before updating the table geometries from the references
(to keep the object in the same start and end places but adapt the geometry)

The parameter _impacts, returned by the function get_editing_session_impacts, allows to update only the objects
which may be impacted by the modifications of an editing session. All the objects of the given roads are updated if it is NULL.
';

-- check_graph_edge_links
CREATE OR REPLACE FUNCTION road_graph.check_graph_edge_links(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between the end of a piece of road and the start of the next piece, for a missing link
    gap_tolerance real = Coalesce((_options->>'gap_tolerance')::real, 150.0);
BEGIN
    RETURN QUERY
    WITH RECURSIVE
    -- Edges of the checked roads, except the roundabouts, whose order starts at their marker,
    -- and the edges starting and ending at the same node
    road_edges AS MATERIALIZED (
        SELECT e.id, e.road_code, e.start_node, e.end_node, e.previous_edge_id, e.next_edge_id, e.geom
        FROM road_graph.edges AS e
        JOIN road_graph.roads AS r ON r.road_code = e.road_code
        WHERE r.road_type != 'roundabout'
        AND e.start_node != e.end_node
        AND (_road_codes IS NULL OR e.road_code = ANY(_road_codes))
    ),
    -- Edges connected to each edge by the nodes: the number of edges of the road starting at its end node,
    -- and ending at its start node, and the connected edge when there is only one.
    -- Joins and not subqueries: the CTE road_edges has no index
    counted AS MATERIALIZED (
        SELECT
            e.*,
            Coalesce(nx.edge_count, 0) AS next_count,
            nx.first_id AS first_next_id,
            Coalesce(pv.edge_count, 0) AS previous_count,
            pv.first_id AS first_previous_id
        FROM road_edges AS e
        LEFT JOIN (
            SELECT a.id, count(*) AS edge_count, min(n.id) AS first_id
            FROM road_edges AS a
            JOIN road_edges AS n
                ON n.road_code = a.road_code AND n.start_node = a.end_node AND n.id != a.id
            GROUP BY a.id
        ) AS nx ON nx.id = e.id
        LEFT JOIN (
            SELECT a.id, count(*) AS edge_count, min(p.id) AS first_id
            FROM road_edges AS a
            JOIN road_edges AS p
                ON p.road_code = a.road_code AND p.end_node = a.start_node AND p.id != a.id
            GROUP BY a.id
        ) AS pv ON pv.id = e.id
    ),
    connected_by_nodes AS MATERIALIZED (
        SELECT
            c.*,
            CASE WHEN c.next_count = 1 THEN c.first_next_id END AS connected_next_id,
            CASE WHEN c.previous_count = 1 THEN c.first_previous_id END AS connected_previous_id
        FROM counted AS c
    ),
    -- Edges starting at the first marker of their road: start of a closed ring
    road_start_edges AS MATERIALIZED (
        SELECT DISTINCT ON (e.road_code) e.id
        FROM (
            SELECT DISTINCT ON (m.road_code) m.road_code, m.geom
            FROM road_graph.markers AS m
            WHERE (_road_codes IS NULL OR m.road_code = ANY(_road_codes))
            ORDER BY m.road_code, m.code, m.abscissa
        ) AS m
        JOIN road_edges AS e
            ON e.road_code = m.road_code
            AND ST_DWithin(ST_StartPoint(e.geom), m.geom, 0.50)
        ORDER BY e.road_code, ST_Distance(ST_StartPoint(e.geom), m.geom), e.id
    ),
    -- Edges closing a loop of a road ending on itself: the edges connected after the edge lead back to it.
    -- The loop starts at an edge whose start node is also the end node of another edge of the road (lasso),
    -- or at the edge starting at the first marker of the road (closed ring).
    -- The edge closing the loop is the last edge of the road: it has no next edge
    closing_walk (loop_edge_id, id, path) AS (
        SELECT c.id, c.connected_next_id, ARRAY[c.connected_next_id]
        FROM connected_by_nodes AS c
        JOIN connected_by_nodes AS n
            ON n.id = c.connected_next_id
        WHERE n.previous_count >= 2
        OR n.id IN (SELECT rs.id FROM road_start_edges AS rs)
        UNION ALL
        SELECT w.loop_edge_id, c.connected_next_id, w.path || c.connected_next_id
        FROM closing_walk AS w
        JOIN connected_by_nodes AS c
            ON c.id = w.id
        WHERE w.id != w.loop_edge_id
        AND c.connected_next_id IS NOT NULL
        AND NOT c.connected_next_id = ANY(w.path)
    ),
    -- Edges opening a loop of a road starting on itself: the edges connected before the edge lead back to it.
    -- The loop ends at an edge whose end node is also the start node of another edge of the road,
    -- or the edge opening the loop starts at the first marker of the road (closed ring).
    -- The edge opening the loop is the first edge of the road: it has no previous edge
    opening_walk (loop_edge_id, id, path) AS (
        SELECT c.id, c.connected_previous_id, ARRAY[c.connected_previous_id]
        FROM connected_by_nodes AS c
        JOIN connected_by_nodes AS p
            ON p.id = c.connected_previous_id
        WHERE p.next_count >= 2
        OR c.id IN (SELECT rs.id FROM road_start_edges AS rs)
        UNION ALL
        SELECT w.loop_edge_id, c.connected_previous_id, w.path || c.connected_previous_id
        FROM opening_walk AS w
        JOIN connected_by_nodes AS c
            ON c.id = w.id
        WHERE w.id != w.loop_edge_id
        AND c.connected_previous_id IS NOT NULL
        AND NOT c.connected_previous_id = ANY(w.path)
    ),
    -- Links between connected edges which would create a cycle, and are not expected
    loop_links AS MATERIALIZED (
        SELECT DISTINCT c.id AS from_id, c.connected_next_id AS to_id
        FROM closing_walk AS w
        JOIN connected_by_nodes AS c
            ON c.id = w.loop_edge_id
        WHERE w.id = w.loop_edge_id
        UNION
        SELECT DISTINCT c.connected_previous_id, c.id
        FROM opening_walk AS w
        JOIN connected_by_nodes AS c
            ON c.id = w.loop_edge_id
        WHERE w.id = w.loop_edge_id
    ),
    -- Edges connected to each edge, without the links creating a cycle
    connected AS MATERIALIZED (
        SELECT
            c.id, c.road_code, c.start_node, c.end_node, c.previous_edge_id, c.next_edge_id, c.geom,
            Coalesce(nx.edge_count, 0) AS next_count,
            Coalesce(pv.edge_count, 0) AS previous_count,
            CASE WHEN nx.edge_count = 1 THEN nx.first_id END AS connected_next_id,
            CASE WHEN pv.edge_count = 1 THEN pv.first_id END AS connected_previous_id
        FROM connected_by_nodes AS c
        LEFT JOIN (
            SELECT a.id, count(*) AS edge_count, min(n.id) AS first_id
            FROM road_edges AS a
            JOIN road_edges AS n
                ON n.road_code = a.road_code AND n.start_node = a.end_node AND n.id != a.id
            LEFT JOIN loop_links AS l
                ON l.from_id = a.id AND l.to_id = n.id
            WHERE l.from_id IS NULL
            GROUP BY a.id
        ) AS nx ON nx.id = c.id
        LEFT JOIN (
            SELECT a.id, count(*) AS edge_count, min(p.id) AS first_id
            FROM road_edges AS a
            JOIN road_edges AS p
                ON p.road_code = a.road_code AND p.end_node = a.start_node AND p.id != a.id
            LEFT JOIN loop_links AS l
                ON l.from_id = p.id AND l.to_id = a.id
            WHERE l.from_id IS NULL
            GROUP BY a.id
        ) AS pv ON pv.id = c.id
    ),
    -- Pieces of road: from each edge without connected previous edge (the head of the piece),
    -- the edges following each other by the nodes, until a gap or a branch
    pieces (head_id, id, depth) AS (
        SELECT c.id, c.id, 0
        FROM connected AS c
        WHERE c.previous_count = 0
        UNION ALL
        SELECT p.head_id, n.id, p.depth + 1
        FROM pieces AS p
        JOIN connected AS c ON c.id = p.id
        JOIN connected AS n ON n.id = c.connected_next_id AND n.previous_count = 1
        WHERE p.depth < 100000
    ),
    -- Ends of the pieces: the edges without any edge of the road starting at their end node
    tails AS (
        SELECT c.*, p.head_id
        FROM connected AS c
        JOIN pieces AS p ON p.id = c.id
        WHERE c.next_count = 0
    ),
    -- Edges before each end of piece, following the current previous edges: a missing link must not go back
    -- to one of them, for example a short road ending near its start
    ancestors (tail_id, id, path) AS (
        SELECT t.id, t.previous_edge_id, ARRAY[t.id]
        FROM tails AS t
        WHERE t.previous_edge_id IS NOT NULL
        UNION ALL
        SELECT a.tail_id, e.previous_edge_id, a.path || a.id
        FROM ancestors AS a
        JOIN road_edges AS e ON e.id = a.id
        WHERE e.previous_edge_id IS NOT NULL
        AND NOT e.previous_edge_id = ANY(a.path || a.id)
    ),
    -- Links across a gap given by the current wrong link: the first edge of the piece of the linked edge
    linked_gaps AS (
        SELECT DISTINCT ON (t.id) t.id AS tail_id, l.head_id AS next_head_id
        FROM tails AS t
        JOIN pieces AS l ON l.id = t.next_edge_id
        WHERE l.head_id != t.head_id
        ORDER BY t.id, l.depth
    ),
    -- Missing links across a gap: the closest piece starting near the end of the edge,
    -- the edge being also the closest end for this piece
    candidate_gaps AS (
        SELECT
            t.id AS tail_id, h.id AS next_head_id,
            row_number() OVER (PARTITION BY t.id ORDER BY ST_Distance(ST_EndPoint(t.geom), ST_StartPoint(h.geom)), h.id)
                AS tail_rank,
            row_number() OVER (PARTITION BY h.id ORDER BY ST_Distance(ST_EndPoint(t.geom), ST_StartPoint(h.geom)), t.id)
                AS head_rank
        FROM tails AS t
        JOIN connected AS h
            ON h.road_code = t.road_code
            AND h.previous_count = 0
            AND h.id != t.head_id
            AND ST_DWithin(ST_EndPoint(t.geom), ST_StartPoint(h.geom), gap_tolerance)
        WHERE NOT EXISTS (SELECT 1 FROM linked_gaps AS g WHERE g.tail_id = t.id)
        AND NOT EXISTS (SELECT 1 FROM linked_gaps AS g WHERE g.next_head_id = h.id)
        AND NOT EXISTS (SELECT 1 FROM ancestors AS a WHERE a.tail_id = t.id AND a.id = h.id)
    ),
    -- Links across the gaps: a piece of road follows only one edge, the current links being kept first
    gaps AS (
        SELECT DISTINCT ON (g.next_head_id) g.tail_id, g.next_head_id
        FROM (
            SELECT l.tail_id, l.next_head_id, 0 AS priority
            FROM linked_gaps AS l
            UNION ALL
            SELECT c.tail_id, c.next_head_id, 1
            FROM candidate_gaps AS c
            WHERE c.tail_rank = 1 AND c.head_rank = 1
        ) AS g
        ORDER BY g.next_head_id, g.priority, g.tail_id
    ),
    -- Next and previous edges contradicting the geometry:
    -- * another edge of the road is connected to the edge,
    -- * or the linked edge is connected to another edge, or connected to the edge in the opposite direction.
    -- The other links, across a gap of the road, are kept
    wrong_links AS (
        SELECT
            c.*,
            c.next_edge_id IS DISTINCT FROM c.connected_next_id AND (
                c.connected_next_id IS NOT NULL
                OR n.connected_previous_id IS NOT NULL
                OR n.connected_next_id = c.id
            ) AS is_next_wrong,
            c.previous_edge_id IS DISTINCT FROM c.connected_previous_id AND (
                c.connected_previous_id IS NOT NULL
                OR p.connected_next_id IS NOT NULL
                OR p.connected_previous_id = c.id
            ) AS is_previous_wrong
        FROM connected AS c
        LEFT JOIN connected AS n ON n.id = c.next_edge_id
        LEFT JOIN connected AS p ON p.id = c.previous_edge_id
    ),
    -- Expected links: the connected edges, the edges on the other side of a gap,
    -- else the current link if it is not wrong, or no link
    expected AS (
        SELECT
            w.*,
            CASE
                WHEN w.connected_next_id IS NOT NULL THEN w.connected_next_id
                WHEN gn.next_head_id IS NOT NULL THEN gn.next_head_id
                WHEN w.is_next_wrong THEN NULL
                ELSE w.next_edge_id
            END AS expected_next_id,
            CASE
                WHEN w.connected_previous_id IS NOT NULL THEN w.connected_previous_id
                WHEN gp.tail_id IS NOT NULL THEN gp.tail_id
                WHEN w.is_previous_wrong THEN NULL
                ELSE w.previous_edge_id
            END AS expected_previous_id
        FROM wrong_links AS w
        LEFT JOIN gaps AS gn ON gn.tail_id = w.id
        LEFT JOIN gaps AS gp ON gp.next_head_id = w.id
    ),
    -- Edges with a link different from the expected one
    issues AS (
        SELECT e.*
        FROM expected AS e
        WHERE e.next_edge_id IS DISTINCT FROM e.expected_next_id
        OR e.previous_edge_id IS DISTINCT FROM e.expected_previous_id
    )
    -- One issue for each road
    SELECT
        'G06'::text,
        'Previous and next edges inconsistent with the geometry'::text,
        'error'::text,
        i.road_code,
        array_agg(i.id ORDER BY i.id),
        NULL::integer[],
        NULL::integer[],
        jsonb_build_object(
            'edge_count', count(*),
            'links', jsonb_agg(
                jsonb_build_object(
                    'edge_id', i.id,
                    'previous_edge_id', i.previous_edge_id,
                    'next_edge_id', i.next_edge_id,
                    'expected_previous_edge_id', i.expected_previous_id,
                    'expected_next_edge_id', i.expected_next_id
                )
                ORDER BY i.id
            )
        ),
        'relink_edges'::text,
        jsonb_build_object('road_code', i.road_code),
        ST_LineInterpolatePoint((array_agg(i.geom ORDER BY i.id))[1], 0.5),
        ST_Multi(ST_Collect(i.geom ORDER BY i.id))
    FROM issues AS i
    GROUP BY i.road_code
    ORDER BY i.road_code
    ;
END;
$$;

COMMENT ON FUNCTION road_graph.check_graph_edge_links(_road_codes text[], _options jsonb) IS 'Check G06 run by the function check_graph: find the edges whose previous or next edge contradicts the geometry.

The previous and next edges (fields previous_edge_id and next_edge_id) give the order of the edges of the road,
used to calculate the references. The next edge of an edge is wrong when it does not start at the end node
of the edge, whereas another edge of the road starts there, or when it is connected to another edge,
or to the edge in the opposite direction. The previous edge is checked the same way. The roundabouts are ignored.

A road can end on itself: the last edge of the road ends at a node of the road (loop), or at its start (closed ring).
This last edge has no next edge, and the first edge of the loop follows the edge before the loop.
A road starting on itself is checked the same way: its first edge has no previous edge.
A closed ring starts at the edge starting at the first marker of the road, which has no previous edge.

When the road is interrupted, for example by a roundabout, the last edge before the gap is linked to the first edge
of the piece of road after it:

* a wrong link across the gap is replaced by a link to the first edge of the piece of the linked edge,
* a missing link is set to the closest piece of road starting less than the option gap_tolerance (150 m by default)
  from the end of the edge, if the edge is also the closest end for this piece, and if this piece is not before
  the edge in the order of the road, for example for a short road ending near its start.

The other links across a gap are kept. A gap between two close nodes is fixed by the check G03.

An issue is returned for each road. The details give the number of edges and, for each edge,
its previous and next edges and the expected ones.
The issue can be fixed with the action relink_edges, which sets the expected previous and next edges
of the road, then calculates again the references of the road.';


-- check_graph_useless_nodes
CREATE OR REPLACE FUNCTION road_graph.check_graph_useless_nodes(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
BEGIN
    RETURN QUERY
    WITH
    -- Nodes with their edges. An edge starting and ending at the node (loop)
    -- is not counted as an edge arriving at or leaving the node
    nodes AS (
        SELECT
            n.id, n.geom,
            count(e.id) AS edge_count,
            array_agg(e.id ORDER BY e.id) FILTER (WHERE e.id IS NOT NULL) AS node_edge_ids,
            array_agg(DISTINCT e.road_code) FILTER (WHERE e.road_code IS NOT NULL) AS node_road_codes,
            count(e.id) FILTER (WHERE e.end_node = n.id AND e.start_node != n.id) AS arriving_count,
            count(e.id) FILTER (WHERE e.start_node = n.id AND e.end_node != n.id) AS leaving_count,
            (array_agg(e.geom) FILTER (WHERE e.end_node = n.id AND e.start_node != n.id))[1] AS arriving_geom,
            (array_agg(e.geom) FILTER (WHERE e.start_node = n.id AND e.end_node != n.id))[1] AS leaving_geom,
            -- links of the arriving and leaving edges: a closed ring starts and ends at the node.
            -- The edges of the roundabouts have no links
            bool_or(e.next_edge_id IS NULL AND r.road_type != 'roundabout')
                FILTER (WHERE e.end_node = n.id AND e.start_node != n.id)
                AS arriving_without_next,
            bool_or(e.previous_edge_id IS NULL AND r.road_type != 'roundabout')
                FILTER (WHERE e.start_node = n.id AND e.end_node != n.id)
                AS leaving_without_previous,
            count(DISTINCT Coalesce(e.no_intersection_cutting, False)) AS cutting_count,
            count(DISTINCT CASE WHEN e.start_node = n.id THEN e.end_node ELSE e.start_node END)
                AS other_node_count
        FROM road_graph.nodes AS n
        LEFT JOIN road_graph.edges AS e
            ON n.id IN (e.start_node, e.end_node)
        LEFT JOIN road_graph.roads AS r
            ON r.road_code = e.road_code
        GROUP BY n.id, n.geom
    ),
    -- Nodes without edge, only when all the roads are checked,
    -- and nodes between two edges of the same road which can be merged:
    -- one edge arrives at the node and the other one leaves it,
    -- with the same value of no_intersection_cutting, they do not form a loop,
    -- and they only touch each other at the node: for example a loop ramp crossing itself cannot be merged.
    -- The node where a closed ring starts and ends is needed: the arriving edge is the last edge of the road,
    -- without next edge, and the leaving edge is its first edge, without previous edge
    issues AS (
        SELECT
            nd.*,
            CASE WHEN nd.edge_count = 0 THEN 'no_edge' ELSE 'two_edges' END AS node_type
        FROM nodes AS nd
        WHERE (nd.edge_count = 0 AND _road_codes IS NULL)
        OR (
            nd.edge_count = 2
            AND cardinality(nd.node_road_codes) = 1
            AND nd.arriving_count = 1
            AND nd.leaving_count = 1
            AND nd.cutting_count = 1
            AND nd.other_node_count = 2
            AND ST_Touches(nd.arriving_geom, nd.leaving_geom)
            AND NOT (nd.arriving_without_next AND nd.leaving_without_previous)
            AND (_road_codes IS NULL OR nd.node_road_codes && _road_codes)
        )
    )
    SELECT
        'G04'::text,
        'Useless node'::text,
        'warning'::text,
        i.node_road_codes[1],
        i.node_edge_ids,
        ARRAY[i.id],
        NULL::integer[],
        jsonb_build_object(
            'node_type', i.node_type,
            'road_codes', to_jsonb(Coalesce(i.node_road_codes, '{}'::text[]))
        ),
        'delete_node'::text,
        jsonb_build_object('node_id', i.id),
        i.geom,
        NULL::geometry
    FROM issues AS i
    ORDER BY i.node_road_codes[1], i.id
    ;
END;
$$;

COMMENT ON FUNCTION road_graph.check_graph_useless_nodes(_road_codes text[], _options jsonb) IS 'Check G04 run by the function check_graph: find the useless nodes, which can be deleted.

An issue is returned for each node without edge (only when all the roads are checked),
and for each node between two edges of the same road which can be merged: one edge arrives at the node
and the other one leaves it, with the same value of no_intersection_cutting, they do not form a loop,
and they only touch each other at the node.
The node where a closed ring starts is not useless: the arriving edge has no next edge,
and the leaving edge has no previous edge (except for the roundabouts, whose edges have no links).
The details give the node type (no_edge or two_edges) and the road code of the edges.

The issue can be fixed with the action delete_node, which deletes the node: the triggers merge the two edges.';


-- check_graph_road_branches
CREATE OR REPLACE FUNCTION road_graph.check_graph_road_branches(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
BEGIN
    RETURN QUERY
    WITH
    -- Start and end points of the edges of the roads, except the roundabouts.
    -- The edges starting and ending at the same node (loops) are ignored:
    -- the short ones are found by the check of the short edges
    edge_ends AS (
        SELECT e.id, e.road_code, e.start_node AS node_id, e.geom
        FROM road_graph.edges AS e
        JOIN road_graph.roads AS r ON r.road_code = e.road_code
        WHERE r.road_type != 'roundabout'
        AND e.start_node != e.end_node
        AND (_road_codes IS NULL OR e.road_code = ANY(_road_codes))
        UNION ALL
        SELECT e.id, e.road_code, e.end_node AS node_id, e.geom
        FROM road_graph.edges AS e
        JOIN road_graph.roads AS r ON r.road_code = e.road_code
        WHERE r.road_type != 'roundabout'
        AND e.start_node != e.end_node
        AND (_road_codes IS NULL OR e.road_code = ANY(_road_codes))
    ),
    -- Nodes with more than two edges of the same road: the road has branches
    branch_nodes AS (
        SELECT x.road_code, x.node_id, array_agg(x.id ORDER BY x.id) AS node_edge_ids
        FROM edge_ends AS x
        GROUP BY x.road_code, x.node_id
        HAVING count(*) > 2
    ),
    -- Direction of the edges at the node: the azimuth of the edges arriving at the node at their end,
    -- and of the edges leaving the node at their start, given by their geometry
    node_edges AS (
        SELECT
            b.road_code, b.node_id, n.geom AS node_geom, x.id, x.geom,
            ST_DWithin(ST_EndPoint(x.geom), n.geom, 0.01) AS is_arriving,
            ST_DWithin(ST_StartPoint(x.geom), n.geom, 0.01) AS is_leaving,
            ST_Azimuth(ST_PointN(x.geom, ST_NPoints(x.geom) - 1), ST_EndPoint(x.geom)) AS end_azimuth,
            ST_Azimuth(ST_StartPoint(x.geom), ST_PointN(x.geom, 2)) AS start_azimuth
        FROM branch_nodes AS b
        JOIN road_graph.nodes AS n ON n.id = b.node_id
        JOIN edge_ends AS x ON x.road_code = b.road_code AND x.node_id = b.node_id
    ),
    -- Nodes where the road ends on itself (loop), or starts on itself: three edges of the road,
    -- two of them following each other (x then y), and the third one (r):
    -- * arriving at the node without next edge, after y in the order of the road (end of the road),
    -- * or leaving the node without previous edge, before x in the order of the road (start of the road).
    -- The links are checked by the check G06
    loop_nodes AS (
        SELECT DISTINCT b.road_code, b.node_id
        FROM branch_nodes AS b
        JOIN node_edges AS x ON x.road_code = b.road_code AND x.node_id = b.node_id AND x.is_arriving
        JOIN node_edges AS y ON y.road_code = b.road_code AND y.node_id = b.node_id AND y.is_leaving
        JOIN road_graph.edges AS ex ON ex.id = x.id AND ex.next_edge_id = y.id
        JOIN node_edges AS r ON r.road_code = b.road_code AND r.node_id = b.node_id AND r.id NOT IN (x.id, y.id)
        JOIN road_graph.edges AS er ON er.id = r.id
        WHERE cardinality(b.node_edge_ids) = 3
        AND (
            (
                r.is_arriving AND er.next_edge_id IS NULL
                AND road_graph.get_edge_links_cycle(r.id, NULL, y.id) IS NOT NULL
            )
            OR (
                r.is_leaving AND er.previous_edge_id IS NULL
                AND road_graph.get_edge_links_cycle(r.id, x.id, NULL) IS NOT NULL
            )
        )
    ),
    -- Main line of the road at the node: the edge arriving at the node and the edge leaving it
    -- which are the most aligned. The other edges are the branches
    main_lines AS (
        SELECT DISTINCT ON (a.road_code, a.node_id)
            a.road_code, a.node_id, a.id AS arriving_id, l.id AS leaving_id
        FROM node_edges AS a
        JOIN node_edges AS l
            ON l.road_code = a.road_code
            AND l.node_id = a.node_id
            AND l.id != a.id
        WHERE a.is_arriving AND l.is_leaving
        -- Deflection angle between the two edges, from 0 (aligned) to pi
        ORDER BY
            a.road_code, a.node_id,
            abs(mod((l.start_azimuth - a.end_azimuth + 3 * pi())::numeric, (2 * pi())::numeric) - pi()),
            a.id, l.id
    )
    SELECT
        'G07'::text,
        'Road with branches'::text,
        'error'::text,
        b.road_code,
        b.node_edge_ids,
        ARRAY[b.node_id],
        NULL::integer[],
        jsonb_build_object(
            'edge_count', cardinality(b.node_edge_ids),
            'main_edge_ids', CASE
                WHEN m.arriving_id IS NULL THEN '[]'::jsonb
                ELSE jsonb_build_array(m.arriving_id, m.leaving_id)
            END,
            'branch_edge_ids', (
                SELECT jsonb_agg(x ORDER BY x)
                FROM unnest(b.node_edge_ids) AS x
                WHERE x IS DISTINCT FROM m.arriving_id AND x IS DISTINCT FROM m.leaving_id
            )
        ),
        NULL::text,
        NULL::jsonb,
        n.geom,
        (
            SELECT ST_Collect(e.geom ORDER BY e.id)
            FROM road_graph.edges AS e
            WHERE e.id = ANY(b.node_edge_ids)
            AND e.id IS DISTINCT FROM m.arriving_id
            AND e.id IS DISTINCT FROM m.leaving_id
        )
    FROM branch_nodes AS b
    JOIN road_graph.nodes AS n ON n.id = b.node_id
    LEFT JOIN main_lines AS m ON m.road_code = b.road_code AND m.node_id = b.node_id
    -- A road ending or starting on itself has no branch
    WHERE NOT EXISTS (
        SELECT 1
        FROM loop_nodes AS l
        WHERE l.road_code = b.road_code AND l.node_id = b.node_id
    )
    ORDER BY b.road_code, b.node_id
    ;
END;
$$;

COMMENT ON FUNCTION road_graph.check_graph_road_branches(_road_codes text[], _options jsonb) IS 'Check G07 run by the function check_graph: find the roads with branches, for example the ramps
or the carriageways of a road using the code of the road.

An issue is returned for each node with more than two edges of the same road. The roundabouts are ignored,
and the edges starting and ending at the same node.
A road can end on itself: its last edge, without next edge, ends at a node of the road (loop).
This node, with three edges of the road, is not a branch. A road starting on itself is accepted the same way.
The main line of the road at the node is given by the edge arriving at the node and the edge leaving it
which are the most aligned: the other edges are the branches. The details give the number of edges at the node,
and the ids of the edges of the main line and of the branches. The line of the issue shows the branches.

The issue must be fixed manually, for example by giving another road code to the edges of the branches.';


-- Merge of the editing sessions: foreign key errors on the nodes
--
-- * The nodes used by roads which have not been copied into the editing session are not deleted anymore.
-- * A production node without edge does not prevent anymore the creation of a node at the same place.

-- is_node_used_by_other_roads(integer)
CREATE OR REPLACE FUNCTION road_graph.is_node_used_by_other_roads(_node_id integer) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    -- The quoted schema name "road_graph" is not replaced by the plugin
    -- when creating the road_graph_editing schema: it is always the production schema
    SELECT EXISTS (
        SELECT 1
        FROM "road_graph".edges AS e
        WHERE (e.start_node = _node_id OR e.end_node = _node_id)
        -- The road of the edge is not in the current schema
        AND NOT EXISTS (
            SELECT 1
            FROM road_graph.roads AS r
            WHERE r.road_code = e.road_code
        )
        -- and the edge has not been copied: its road could have been renamed or deleted since
        AND NOT EXISTS (
            SELECT 1
            FROM road_graph.editing_sessions AS s
            WHERE s.cloned_ids->'edges' ? e.id::text
        )
    );
$$;

COMMENT ON FUNCTION road_graph.is_node_used_by_other_roads(_node_id integer) IS 'Check if the given node is used, in the production schema, by edges which have not been copied into the editing session.

Only the roads crossing the polygon of the editing session are copied. Outside this polygon, the nodes of these roads
can also be used by other roads, which are not visible in the editing schema: these nodes must not be deleted,
and the edges around them must not be merged.

It returns True if such an edge exists. It always returns False in the production schema.';


-- before_node_delete()
CREATE OR REPLACE FUNCTION road_graph.before_node_delete() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    edges_data record;
    merge_result boolean;
    _set_config text;
    raise_notice text;
BEGIN
    -- Keep the node if it is used by roads which have not been copied into the editing session
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') != '1'
        AND road_graph.is_node_used_by_other_roads(OLD.id)
    THEN
        -- Deletion made by the triggers of the edges: the node is only kept
        IF pg_trigger_depth() > 1 THEN
            RETURN NULL;
        END IF;
        RAISE EXCEPTION 'Node n° % cannot be deleted because it is used by roads outside the editing session polygon',
            OLD.id;
    END IF;

    -- Set config to avoid the other triggers (after edge actions)
    -- to delete it again, which will raise an exception
    SELECT set_config('road.graph.node.already.deleted', OLD.id::text, true)
    INTO _set_config
    ;

    -- Trigger disabled by session variable
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
    THEN
        RETURN OLD;
    END IF;

    -- Check if we must log
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');

    -- Check if the node is linked to exactly two edges of the same road
    -- If not, raise an exception
    -- If yes, merge the two edges
    SELECT INTO edges_data
        count(*) AS nb_edges,
        array_agg(DISTINCT e.road_code) AS road_codes,
        array_agg(e.id) AS edge_ids
    FROM road_graph.edges AS e
    WHERE True
    AND OLD.id IN (e.start_node, e.end_node)
    ;
    -- Return OLD if the node is not linked to an edge
    IF edges_data.nb_edges = 0 THEN
        IF raise_notice IN ('info', 'debug') THEN
            RAISE NOTICE '% BEFORE NODE % n° % %, node is not linked to any edge',
                repeat('    ', pg_trigger_depth()::integer),
                TG_OP, OLD.id, ST_AsText(OLD.geom)
            ;
        END IF;
        RETURN OLD;
    END IF;

    -- Log
    IF raise_notice IN ('info', 'debug') THEN
        RAISE NOTICE '% BEFORE NODE % n° % %, node is linked to % edge(s) and % road code(s)',
            repeat('    ', pg_trigger_depth()::integer),
            TG_OP, OLD.id, ST_AsText(OLD.geom),
            edges_data.nb_edges,
            array_length(edges_data.road_codes, 1)
        ;
    END IF;

    -- Raise an exception if the node is linked to more than two edges or to two edges with different road codes
    IF edges_data.nb_edges != 2 OR array_length(edges_data.road_codes, 1) != 1 THEN
        RAISE EXCEPTION 'Node n° % cannot be deleted because it is linked to % edge(s) and % road code(s)',
            OLD.id, edges_data.nb_edges, array_length(edges_data.road_codes, 1);
    END IF;

    -- Merge the two edges
    IF raise_notice IN ('info', 'debug') THEN
        RAISE NOTICE 'We must merge - % ',
            array_to_string(edges_data.edge_ids, ' et ')
        ;
    END IF;
    SELECT road_graph.merge_edges(edges_data.edge_ids[1], edges_data.edge_ids[2]) AS merge_edges
    INTO merge_result;

    RETURN OLD;
END;
$$;

COMMENT ON FUNCTION road_graph.before_node_delete() IS 'When a node is deleted, we update all the edges linked to it to keep the graph consistent.
We also merge edges if the deleted node was between two edges.
A node used by roads which have not been copied into the editing session is kept (see is_node_used_by_other_roads):
an exception is raised if the user deletes it.
';


-- after_edge_delete()
CREATE OR REPLACE FUNCTION road_graph.after_edge_delete() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    has_changed boolean;
    test_edges record;
    merge_result boolean;
    node_already_deleted integer;
    update_edge_references_result boolean;
    raise_notice text;
BEGIN
    -- Trigger disabled by session variable
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
    THEN
        RETURN OLD;
    END IF;

    -- Raise notice ?
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');

    -- Get node ID which has been manually deleted by user
    -- and must not be deleted twice
    node_already_deleted = road_graph.get_current_setting('road.graph.node.already.deleted', '-1');

    -- Check if old referenced nodes are still referenced by edges
    -- If not, delete them
    -- Upstream node
    DELETE FROM road_graph.nodes
    WHERE id = OLD.start_node
    AND id != node_already_deleted
    AND NOT EXISTS (
        SELECT id
        FROM road_graph.edges
        WHERE start_node = OLD.start_node
        OR end_node = OLD.start_node
    )
    ;
    -- Downstream node
    DELETE FROM road_graph.nodes
    WHERE id = OLD.end_node
    AND id != node_already_deleted
    AND NOT EXISTS (
        SELECT id
        FROM road_graph.edges
        WHERE start_node = OLD.end_node
        OR end_node = OLD.end_node
    );

    -- Merge edges which were linked to the deleted node
    -- ONLY if
    -- there are only 2 edges linked to the node
    -- AND if these edges have the same road code
    -- AND the road_code is not the same as the deleted edge
    -- to avoid merging the remaining edge with the next one which has the same road code
    -- a/ Node A - OLD.end_node
    -- RAISE NOTICE 'Node A - %', OLD.end_node;
    SELECT INTO test_edges
        count(DISTINCT t.id) AS nb,
        array_agg(DISTINCT t.id) AS ids,
        count(DISTINCT t.road_code) AS nb_road_codes,
        max(t.road_code) AS road_code
    FROM road_graph.edges AS t
    WHERE TRUE
    AND (OLD.end_node = t.end_node OR OLD.end_node = t.start_node)
    AND t.id != OLD.id
    ;
    -- Only merge edges if they are only 2 and if road_code is the same
    -- And if road_code is not the same as the deleted edge
    IF
        test_edges.nb = 2
        AND test_edges.nb_road_codes = 1
        -- prevent to merge the remaining edge with the next one which has the same road code as the deleted edge
        AND test_edges.road_code != OLD.road_code
        -- the node is not used by roads which have not been copied into the editing session
        AND NOT road_graph.is_node_used_by_other_roads(OLD.end_node)
    THEN
        IF raise_notice IN ('yes', 'info', 'debug') THEN
            RAISE NOTICE 'after_edge_delete % OLD.end_node - We must merge - % ',
                OLD.id, array_to_string(test_edges.ids, ' et ')
            ;
        END IF;
        SELECT road_graph.merge_edges(test_edges.ids[1], test_edges.ids[2]) AS merge_edges
        INTO merge_result;
    END IF;

    -- b/ Node B - OLD.start_node
    -- RAISE NOTICE 'Node B - %', OLD.start_node;
    SELECT INTO test_edges
        count(DISTINCT t.id) AS nb,
        array_agg(DISTINCT t.id) AS ids,
        count(DISTINCT t.road_code) AS nb_road_codes,
        max(t.road_code) AS road_code
    FROM road_graph.edges AS t
    WHERE TRUE
    AND (OLD.start_node = t.end_node OR OLD.start_node = t.start_node)
    AND t.id != OLD.id
    ;
    -- Only merge edges if they are only 2 and if road_code is the same
    IF
        test_edges.nb = 2
        AND test_edges.nb_road_codes = 1
        AND test_edges.road_code != OLD.road_code
        AND NOT road_graph.is_node_used_by_other_roads(OLD.start_node)
    THEN
        IF raise_notice IN ('yes', 'info', 'debug') THEN
            RAISE NOTICE 'after_edge_delete % OLD.start_node - We must merge - % ',
                OLD.id, array_to_string(test_edges.ids, ' et ')
            ;
        END IF;
        SELECT road_graph.merge_edges(test_edges.ids[1], test_edges.ids[2]) AS merge_edges
        INTO merge_result;
    END IF;

    -- Update road references if there is at least one edge left
    -- for the road
    IF (
        SELECT count(e.*)
        FROM road_graph.edges AS e
        WHERE e.road_code = OLD.road_code
        AND e.id != OLD.id
    ) > 0
    THEN
        -- First update previous and next edges
        -- previous
        SET LOCAL road.graph.edge.ref.calc.disabled = 'yes';

        UPDATE road_graph.edges AS e
        SET next_edge_id = (
            SELECT s.id
            FROM road_graph.edges AS s
            WHERE s.id = OLD.next_edge_id
        )
        WHERE e.next_edge_id = OLD.id
        ;
        -- next
        UPDATE road_graph.edges AS e
        SET previous_edge_id = (
            SELECT s.id
            FROM road_graph.edges AS s
            WHERE s.id = OLD.previous_edge_id
        )
        WHERE e.previous_edge_id = OLD.id
        ;

        -- Set back the value
        SET LOCAL road.graph.edge.ref.calc.disabled = 'no';

        -- Calculate references
        IF raise_notice IN ('info', 'debug') THEN
            RAISE NOTICE '% AFTER EDGE % N° %, update all road edges references: %',
                REPEAT('    ', pg_trigger_depth()::INTEGER), TG_OP, OLD.id,
                update_edge_references_result::text
            ;
        END IF;
        -- Only from the previous edge, or else the next edge, of the deleted edge
        SELECT INTO update_edge_references_result
            road_graph.update_edge_references(OLD.road_code, NULL, ARRAY[OLD.previous_edge_id, OLD.next_edge_id])
        ;

    END IF;

    RETURN OLD;
END;
$$;

COMMENT ON FUNCTION road_graph.after_edge_delete() IS 'Lors de la suppression d''un tronçon, on supprime les Nodes qui étaient rattachés aux sommets amont et aval du tronçon,
uniquement si ces derniers ne sont plus rattachés à aucun autre tronçon.
On fusionne aussi les tronçons collés plus liés par les possibles noeuds supprimés
';


-- merge_two_edges(integer, integer)
CREATE OR REPLACE FUNCTION road_graph.merge_two_edges(_edge_id_a integer, _edge_id_b integer) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    edge_a record;
    edge_b record;
    node_id integer;
    kept_id integer;
    is_node_kept boolean;
BEGIN
    -- The two edges must exist, be different, have the same road and share a node,
    -- the end of one edge being the start of the other one
    SELECT e.* INTO edge_a FROM road_graph.edges AS e WHERE e.id = _edge_id_a;
    SELECT e.* INTO edge_b FROM road_graph.edges AS e WHERE e.id = _edge_id_b;
    IF edge_a.id IS NULL OR edge_b.id IS NULL OR edge_a.id = edge_b.id THEN
        RAISE EXCEPTION 'Two different existing edges must be given: % and %', _edge_id_a, _edge_id_b;
    END IF;
    IF edge_a.road_code != edge_b.road_code THEN
        RAISE EXCEPTION 'The edges % and % do not have the same road: % and %',
            edge_a.id, edge_b.id, edge_a.road_code, edge_b.road_code;
    END IF;
    IF edge_a.end_node = edge_b.start_node AND edge_a.start_node != edge_b.end_node THEN
        node_id = edge_a.end_node;
    ELSIF edge_b.end_node = edge_a.start_node AND edge_b.start_node != edge_a.end_node THEN
        node_id = edge_b.end_node;
    ELSE
        RAISE EXCEPTION 'The edges % and % must follow each other: '
            'the end node of one edge must be the start node of the other one',
            edge_a.id, edge_b.id;
    END IF;

    -- The node is kept if it is used by other edges, for example another road starting there:
    -- the merged edge must then not be cut at the intersections, else the node would split it again
    is_node_kept = EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        WHERE e.id NOT IN (edge_a.id, edge_b.id)
        AND node_id IN (e.start_node, e.end_node)
    )
    -- or by roads which have not been copied into the editing session
    OR road_graph.is_node_used_by_other_roads(node_id);
    IF is_node_kept THEN
        UPDATE road_graph.edges AS e
        SET no_intersection_cutting = True
        WHERE e.id IN (edge_a.id, edge_b.id)
        AND NOT Coalesce(e.no_intersection_cutting, False)
        ;
    END IF;

    -- Merge the edges: the edge with the lowest id is kept
    PERFORM road_graph.merge_edges(edge_a.id, edge_b.id);
    kept_id = least(edge_a.id, edge_b.id);

    IF is_node_kept THEN
        RETURN format(
            'The edges %s and %s have been merged into the edge %s. The node %s is kept for the other edges: '
            'the edge %s is marked as not to be cut at the intersections',
            edge_a.id, edge_b.id, kept_id, node_id, kept_id
        );
    END IF;
    RETURN format('The edges %s and %s have been merged into the edge %s', edge_a.id, edge_b.id, kept_id);
END;
$$;

COMMENT ON FUNCTION road_graph.merge_two_edges(_edge_id_a integer, _edge_id_b integer) IS 'Merge two edges of the same road following each other, used by the action Merge the 2 selected edges.

The edge with the lowest id is kept, and gets the geometry of the other edge (see merge_edges).
The node between the edges is kept if it is used by other edges, for example a road starting on a bridge
above the merged road: the merged edge is then marked as not to be cut at the intersections (no_intersection_cutting).
An exception is raised if the edges do not exist, do not have the same road, or do not follow each other.

It returns the message describing the merge.';


-- create_queries_from_editing_session(integer)
CREATE OR REPLACE FUNCTION road_graph.create_queries_from_editing_session(_editing_session_id integer) RETURNS TABLE(sql_text text)
    LANGUAGE plpgsql
    AS $$
DECLARE
    editing_session_record record;
BEGIN
    RETURN QUERY
    WITH
    items AS (
        SELECT t.item, t.item_order
        FROM unnest(array['nodes', 'roads', 'edges', 'markers']) WITH ORDINALITY AS t(item, item_order)
    ),
    ids AS (
        SELECT item, item_order, logged_ids->item AS item_ids
        FROM items, "road_graph".editing_sessions
        WHERE status = 'edited'
        AND id = _editing_session_id
    ),
    item_cols AS (
        SELECT item, string_agg(c.column_name, ', ' ORDER BY ordinal_position) AS cols
        FROM items, information_schema.columns c
        WHERE table_schema = 'road_graph'
        AND table_name = item
        AND c.column_name != 'id'
        GROUP BY item
    ),
    queries AS (
        SELECT item, item_order, "key"::integer AS id, "value" AS op
        FROM ids, jsonb_each_text(item_ids)
    )
    SELECT concat(
        CASE
            WHEN op = 'I' THEN 'INSERT INTO'
            WHEN op = 'U' THEN 'UPDATE'
            WHEN op = 'D' THEN 'DELETE FROM'
        END, ' ',
        '"road_graph".', q.item, ' AS t ',
        CASE
            WHEN op = 'I' THEN 'SELECT * FROM road_graph_editing.' || q.item || ' AS s '
            WHEN op = 'U' THEN concat(
                ' SET (', c.cols, ') = (',
                's.', replace(c.cols, ', ', ', s.'),
                ') FROM road_graph_editing.',  q.item, ' AS s '
            )
            WHEN op = 'D' THEN ''
        END, ' ',
        CASE
            WHEN op = 'I' THEN ' WHERE s.id = ' || id::text
            WHEN op = 'U' THEN ' WHERE s.id = t.id AND t.id = ' || id::text
            WHEN op = 'D' THEN ' WHERE t.id = ' || id::text
        END,
        CASE
            -- A node which cannot be inserted because of its geometry must not be ignored:
            -- its edges would reference a missing node
            WHEN op = 'I' AND q.item = 'nodes' THEN ' ON CONFLICT (id) DO NOTHING '
            WHEN op = 'I' THEN ' ON CONFLICT DO NOTHING '
            -- Keep the nodes used by edges which have not been copied into the editing session
            WHEN op = 'D' AND q.item = 'nodes' THEN concat(
                ' AND NOT EXISTS (',
                'SELECT 1 FROM "road_graph".edges AS e',
                ' WHERE (e.start_node = t.id OR e.end_node = t.id)',
                ' AND NOT EXISTS (',
                'SELECT 1 FROM "road_graph".editing_sessions AS es',
                ' WHERE es.id = ', _editing_session_id,
                ' AND es.cloned_ids->''edges'' ? e.id::text',
                '))'
            )
            ELSE ''
        END,
        ';'
    ) AS sql
    FROM queries AS q, item_cols AS c
    WHERE q.item = c.item
    -- For each table, delete, then update, then insert: a new object can replace a deleted or moved one
    ORDER BY q.item_order, array_position(ARRAY['D', 'U', 'I'], q.op), q.id
    ;

END;
$$;

COMMENT ON FUNCTION road_graph.create_queries_from_editing_session(_editing_session_id integer) IS 'Build SQL queries to run from the editing_sessions.logged_ids column content for the given editing session.

For each table, the objects are deleted, then updated, then inserted.
The nodes used by edges which have not been copied into the editing session are not deleted.';


-- merge_editing_session_data(integer)
CREATE OR REPLACE FUNCTION road_graph.merge_editing_session_data(_editing_session_id integer) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'road_graph', 'public'
    AS $$
DECLARE
    editing_session_record record;
    sql_record record;
    road_codes text[];
    impacts jsonb;
    managed_object record;
    updated_objects_number integer;
    _set_config text;
    _toggle_triggers boolean;
BEGIN
    -- Get editing session record
    SELECT INTO editing_session_record
    *
    FROM "road_graph".editing_sessions
    WHERE id = _editing_session_id
    ;

    IF editing_session_record.id IS NULL THEN
        RAISE EXCEPTION 'There is no editing session in the database with given id % !', _editing_session_id;
    END IF;

    IF editing_session_record.status != 'edited' THEN
        RAISE EXCEPTION 'The given id % does not correspond to editing session with status ''edited'' !', _editing_session_id;
    END IF;

    -- Disable topology triggers
    SELECT set_config('road.graph.disable.trigger', '1'::text, true)
        INTO _set_config;
    SELECT road_graph.toggle_foreign_key_constraints(FALSE)
        INTO _toggle_triggers;

    -- Get the road codes concerned by the editing session
    SELECT INTO road_codes
        "road_graph".get_updated_roads_from_editing_session(_editing_session_id)
    ;

    -- Get the impacts of the editing session on the roads, to update only the managed objects
    -- which may be impacted by the modifications.
    -- It must be calculated before the merge, since it compares the production and editing data.
    -- Only the roads whose edges geometries or markers have changed are impacted:
    -- the other edges have only been updated by the calculation of their references
    SELECT INTO impacts
        "road_graph".get_editing_session_impacts(_editing_session_id)
    ;
    SELECT INTO road_codes
        array_agg(i->>'road_code')
    FROM jsonb_array_elements(Coalesce(impacts, '[]'::jsonb)) AS i
    ;

    -- Delete the production nodes without edge located exactly at the same place as a node of the editing session.
    -- They have not been copied into the editing session, for example if they have been created since,
    -- and the node of the editing session could not be inserted (unique geometry).
    -- The copied nodes are kept: they can have been moved and linked to an edge in the editing session
    DELETE FROM "road_graph".nodes AS t
    USING road_graph_editing.nodes AS s
    WHERE t.geom = s.geom
    AND t.id != s.id
    AND NOT EXISTS (
        SELECT 1
        FROM road_graph_editing.nodes AS c
        WHERE c.id = t.id
    )
    AND NOT EXISTS (
        SELECT 1
        FROM "road_graph".edges AS e
        WHERE e.start_node = t.id OR e.end_node = t.id
    )
    ;

    -- Create SQL to run for each edited data
    FOR sql_record IN
        SELECT
            sql_text
        FROM "road_graph".create_queries_from_editing_session(_editing_session_id)
    LOOP
       -- RAISE NOTICE 'SQL = %', sql_record.sql_text;
       EXECUTE sql_record.sql_text;
    END LOOP;

    -- Re-enable triggers
    SELECT set_config('road.graph.disable.trigger', '0'::text, true)
    INTO _set_config;
    SELECT road_graph.toggle_foreign_key_constraints(TRUE)
        INTO _toggle_triggers;

    -- Update the managed objects concerned by the editing session changes
    IF road_codes IS NOT NULL AND array_length(road_codes, 1) > 0 THEN
        -- Disable the trigger (to avoid calculate_managed_object_references to be executed)
        SELECT set_config('road.graph.disable.trigger', '1'::text, true)
        INTO _set_config;
        -- Loop for each managed_object tables
        FOR managed_object IN
            SELECT o.*
            FROM "road_graph".managed_objects AS o
        LOOP
            SELECT INTO updated_objects_number
                road_graph.update_managed_objects_on_graph_change(
                    managed_object.schema_name,
                    managed_object.table_name,
                    road_codes,
                    impacts
                )
            ;
            RAISE NOTICE 'Number of updated managed objects for "%"."%": %',
                managed_object.schema_name,
                managed_object.table_name,
                Coalesce(updated_objects_number, 0)
            ;
        END LOOP;
        -- Re-enable triggers
        SELECT set_config('road.graph.disable.trigger', '0'::text, true)
        INTO _set_config;

    ELSE
        -- No object has been updated: empty the list of the objects updated by the previous merge
        UPDATE "road_graph".managed_objects
        SET (
            last_updated_objects_ids,
            last_update
        ) = (
            ARRAY[]::integer[],
            now()::timestamp(0)
        );

    END IF;

    -- Truncate road_graph_editing tables
    TRUNCATE road_graph_editing.roads CASCADE;
    TRUNCATE road_graph_editing.markers CASCADE;
    TRUNCATE road_graph_editing.edges CASCADE;
    TRUNCATE road_graph_editing.nodes CASCADE;
    TRUNCATE road_graph_editing.editing_sessions CASCADE;
    TRUNCATE road_graph_editing.graph_issues RESTART IDENTITY;

    -- Delete merged editing session
    DELETE FROM "road_graph".editing_sessions
    WHERE id = _editing_session_id
    ;

    -- Refresh the materialized view of the last updated managed objects
    REFRESH MATERIALIZED VIEW CONCURRENTLY road_graph.vm_managed_objects;

    RETURN True;
END;
$$;

COMMENT ON FUNCTION road_graph.merge_editing_session_data(_editing_session_id integer) IS 'Copy data from the given editing session into the road_graph schema.

The production nodes without edge located at the same place as a node of the editing session are replaced by this node.';


-- get_road_point_from_reference(text, integer, real, real, text)
CREATE OR REPLACE FUNCTION road_graph.get_road_point_from_reference(_road_code text, _marker_code integer, _abscissa real, _offset real, _side text) RETURNS jsonb
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
DECLARE
    get_downstream_multilinestring_from_reference record;
    _closest_marker_abscissa real;
    _downstream_road geometry(MULTILINESTRING, 2154);
    _measured_road geometry;
    _measure double precision;
    result_point geometry(POINT, 2154);
    raise_notice text;
BEGIN

    -- Notice
    raise_notice = coalesce(current_setting('road.graph.raise.notice', true), 'no');

    -- Add default values for offset and side if they are NULL
    _offset = Coalesce(_offset, 0.0);
    _side = Coalesce(_side, 'right');

    -- Get downstream MULTILINESTRING
    SELECT
        closest_marker_abscissa,
        downstream_road
    FROM
        jsonb_to_record(
            road_graph.get_downstream_multilinestring_from_reference(
                _road_code, _marker_code, _abscissa
            )
        ) AS (
            road_code text, marker_code integer, abscissa real,
            closest_marker_abscissa real,
            downstream_road geometry(MULTILINESTRING, 2154)
        )
    INTO get_downstream_multilinestring_from_reference
    ;

    _closest_marker_abscissa = get_downstream_multilinestring_from_reference.closest_marker_abscissa;
    _downstream_road = get_downstream_multilinestring_from_reference.downstream_road;

    -- Distance from the marker
    _measure = _abscissa - _closest_marker_abscissa;

    -- The downstream road starts with a part without length when the marker is at the end of an edge.
    -- ST_LocateAlong returns a point without offset for such a part, or an error if there is nothing after it:
    -- it is removed, or replaced by the edge ending at the marker if the point is at the marker
    SELECT INTO _measured_road
        ST_Collect(d.geom ORDER BY d.path)
    FROM ST_Dump(_downstream_road) AS d
    WHERE ST_Length(d.geom) > 0
    ;
    IF _downstream_road IS NOT NULL
        AND (
            _measured_road IS NULL
            OR (_measure <= 0 AND ST_Length(ST_GeometryN(_downstream_road, 1)) = 0)
        )
    THEN
        SELECT INTO _measured_road
            ST_Multi(e.geom)
        FROM road_graph.edges AS e
        WHERE e.road_code = _road_code
        ORDER BY ST_Distance(ST_EndPoint(e.geom), ST_StartPoint(ST_GeometryN(_downstream_road, 1))), e.start_cumulative
        LIMIT 1
        ;
        _measure = ST_Length(_measured_road);
    END IF;

    -- Add measure to the road part from 0 to length
    _measured_road = ST_AddMeasure(_measured_road, 0, ST_Length(_measured_road));

    -- The distance cannot be above the measure of the last point of the road:
    -- it can be slightly different from the length, because of the rounding
    _measure = LEAST(
        _measure,
        ST_M(ST_EndPoint(ST_GeometryN(_measured_road, ST_NumGeometries(_measured_road))))
    );

    -- Return point
    SELECT INTO result_point
    ST_ReducePrecision(
        -- extract first point of resulting multipoint from ST_LocateAlong
        ST_GeometryN(
            -- Remove M measure from the result multipoint
            ST_Force2D(
                -- Locate the point on the measured road part
                ST_LocateAlong(
                    _measured_road,
                    _measure,
                    -- JSON helper to choose side and offset
                    ((json_build_object('left', +1, 'right', -1))->>("_side"))::integer * "_offset"
                )
            )
            , 1
        ),
        0.01
    )::geometry(POINT, 2154)
    ;

    -- Return full JSONb with parameters and computed geometry
    RETURN jsonb_build_object(
        'road_code', _road_code,
        'marker_code', _marker_code,
        'abscissa', _abscissa,
        'offset', _offset,
        'side', _side,
        'closest_marker_abscissa', _closest_marker_abscissa,
        'geom', result_point
    );

END;
$$;


-- FUNCTION get_road_point_from_reference(_road_code text, _marker_code integer, _abscissa real, _offset real, _side text)
COMMENT ON FUNCTION road_graph.get_road_point_from_reference(_road_code text, _marker_code integer, _abscissa real, _offset real, _side text) IS 'Returns a JSON object with the given references and the geometry of the corresponding point.

The offset is applied perpendicularly to the road. If the abscissa is above the length of the road
after the marker, the end of the road is used.
';


-- Copy the nodes without edge into the editing session, so that they can be deleted

-- copy_data_to_editing_session(integer)
CREATE OR REPLACE FUNCTION road_graph.copy_data_to_editing_session(_editing_session_id integer) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'public', 'pg_temp'
    AS $$
DECLARE
    editing_session_record record;
    _set_config text;
BEGIN
    -- Get editing session record
    SELECT INTO editing_session_record
    *
    FROM road_graph.editing_sessions
    WHERE id = _editing_session_id
    ;
    IF editing_session_record.id IS NULL THEN
        RAISE EXCEPTION 'There is no editing session in the database with given id % !', _editing_session_id;
    END IF;

    IF editing_session_record.status != 'created' THEN
        RAISE EXCEPTION 'The given id % does not correspond to editing session with status ''created'' !', _editing_session_id;
    END IF;

    -- Disable triggers
    SELECT set_config('road.graph.disable.trigger', '1'::text, true)
    INTO _set_config;

    -- Truncate tables
    TRUNCATE road_graph_editing.roads CASCADE;
    TRUNCATE road_graph_editing.markers CASCADE;
    TRUNCATE road_graph_editing.edges CASCADE;
    TRUNCATE road_graph_editing.nodes CASCADE;
    TRUNCATE road_graph_editing.editing_sessions CASCADE;
    TRUNCATE road_graph_editing.glossary_road_class CASCADE;
    TRUNCATE road_graph_editing.graph_issues RESTART IDENTITY;

    -- Re-insert glossary
    INSERT INTO road_graph_editing.glossary_road_class
    SELECT *
    FROM road_graph.glossary_road_class
    ;

    -- Get roads to edit
    WITH
    edges_roads AS (
        SELECT DISTINCT e.road_code
        FROM road_graph.edges AS e
        JOIN road_graph.editing_sessions AS s
            ON ST_Intersects(s.geom, e.geom)
        WHERE s.id = _editing_session_id
    ),
    roads AS (
        SELECT DISTINCT r.*
        FROM road_graph.roads AS r
        JOIN edges_roads AS e
            ON r.road_code = e.road_code
    )
    INSERT INTO road_graph_editing.roads
    SELECT *
    FROM roads
    ;

    -- Get nodes to edit
    WITH
    edges_roads AS (
        SELECT DISTINCT e.road_code
        FROM road_graph.edges AS e
        JOIN road_graph.editing_sessions AS s
            ON ST_Intersects(s.geom, e.geom)
        WHERE s.id = _editing_session_id
    ),
    edges AS (
        SELECT DISTINCT e.start_node, e.end_node
        FROM road_graph.edges AS e
        JOIN edges_roads AS er
            ON e.road_code = er.road_code
    ),
    nodes AS (
        SELECT DISTINCT n.*
        FROM road_graph.nodes AS n
        JOIN edges AS e
            ON n.id IN (e.start_node, e.end_node)
    )
    INSERT INTO road_graph_editing.nodes
    SELECT *
    FROM nodes
    ;

    -- Get also the nodes without edge inside the polygon: they can be found and deleted
    -- by the check G04, and used by the new edges instead of creating another node at the same place
    INSERT INTO road_graph_editing.nodes
    SELECT n.*
    FROM road_graph.nodes AS n
    JOIN road_graph.editing_sessions AS s
        ON ST_Intersects(s.geom, n.geom)
    WHERE s.id = _editing_session_id
    AND NOT EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        WHERE e.start_node = n.id
    )
    AND NOT EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        WHERE e.end_node = n.id
    )
    ;

    -- Get edges to edit
    WITH
    edges_roads AS (
        SELECT DISTINCT e.road_code
        FROM road_graph.edges AS e
        JOIN road_graph.editing_sessions AS s
            ON ST_Intersects(s.geom, e.geom)
        WHERE s.id = _editing_session_id
    ),
    edges AS (
        SELECT DISTINCT e.*
        FROM road_graph.edges AS e
        JOIN edges_roads AS er
            ON e.road_code = er.road_code
    )
    INSERT INTO road_graph_editing.edges
    SELECT *
    FROM edges
    ;

    -- Get markers to edit
    WITH
    edges_roads AS (
        SELECT DISTINCT e.road_code
        FROM road_graph.edges AS e
        JOIN road_graph.editing_sessions AS s
            ON ST_Intersects(s.geom, e.geom)
        WHERE s.id = _editing_session_id
    ),
    markers AS (
        SELECT DISTINCT m.*
        FROM road_graph.markers AS m
        JOIN edges_roads AS er
            ON m.road_code = er.road_code
    )
    INSERT INTO road_graph_editing.markers
    SELECT *
    FROM markers
    ;

    -- Replace identities by road_schema sequences to get correct ids
    BEGIN
        ALTER TABLE road_graph_editing.roads ALTER COLUMN id DROP IDENTITY;
        ALTER TABLE road_graph_editing.nodes ALTER COLUMN id DROP IDENTITY;
        ALTER TABLE road_graph_editing.markers ALTER COLUMN id DROP IDENTITY;
        ALTER TABLE road_graph_editing.edges ALTER COLUMN id DROP IDENTITY;
    EXCEPTION WHEN OTHERS THEN
        RAISE NOTICE 'Cannot drop identity in road_graph_editing tables';
    END;
    -- roads
    ALTER TABLE road_graph_editing.roads
        ALTER COLUMN id SET DEFAULT nextval(pg_get_serial_sequence('road_graph.roads', 'id'));
    -- nodes
    ALTER TABLE road_graph_editing.nodes
        ALTER COLUMN id SET DEFAULT nextval(pg_get_serial_sequence('road_graph.nodes', 'id'));
    -- markers
    ALTER TABLE road_graph_editing.markers
        ALTER COLUMN id SET DEFAULT nextval(pg_get_serial_sequence('road_graph.markers', 'id'));
    -- edges
    ALTER TABLE road_graph_editing.edges
        ALTER COLUMN id SET DEFAULT nextval(pg_get_serial_sequence('road_graph.edges', 'id'));

    -- Set ids in the editing_sessions
    UPDATE road_graph.editing_sessions
    SET cloned_ids = jsonb_build_object(
        'roads', (SELECT jsonb_agg(id::text) FROM road_graph_editing.roads),
        'nodes', (SELECT jsonb_agg(id::text) FROM road_graph_editing.nodes),
        'markers', (SELECT jsonb_agg(id::text) FROM road_graph_editing.markers),
        'edges', (SELECT jsonb_agg(id::text) FROM road_graph_editing.edges)
    ),
    "status" = 'cloned'
    WHERE id = _editing_session_id
    ;

    -- In the table road_graph_editing.editing_sessions
    -- keep only the current editing session
    -- This table will be used by the trigger editing_survey
    -- to collect changes in the editing_sessions tables
    TRUNCATE road_graph_editing.editing_sessions RESTART IDENTITY;
    INSERT INTO road_graph_editing.editing_sessions
    SELECT * FROM road_graph.editing_sessions
    WHERE id = _editing_session_id
    ;

    -- Audit trigger on road_graph_editing tables
    DROP TRIGGER IF EXISTS trg_editing_survey ON road_graph_editing.roads;
    CREATE TRIGGER trg_editing_survey
    AFTER INSERT OR UPDATE OR DELETE ON road_graph_editing.roads
    FOR EACH ROW EXECUTE PROCEDURE road_graph.editing_survey();
    DROP TRIGGER IF EXISTS trg_editing_survey ON road_graph_editing.nodes;
    CREATE TRIGGER trg_editing_survey
    AFTER INSERT OR UPDATE OR DELETE ON road_graph_editing.nodes
    FOR EACH ROW EXECUTE PROCEDURE road_graph.editing_survey();
    DROP TRIGGER IF EXISTS trg_editing_survey ON road_graph_editing.markers;
    CREATE TRIGGER trg_editing_survey
    AFTER INSERT OR UPDATE OR DELETE ON road_graph_editing.markers
    FOR EACH ROW EXECUTE PROCEDURE road_graph.editing_survey();
    DROP TRIGGER IF EXISTS trg_editing_survey ON road_graph_editing.edges;
    CREATE TRIGGER trg_editing_survey
    AFTER INSERT OR UPDATE OR DELETE ON road_graph_editing.edges
    FOR EACH ROW EXECUTE PROCEDURE road_graph.editing_survey();

    -- Re-enable triggers
    SELECT set_config('road.graph.disable.trigger', '0'::text, true)
    INTO _set_config;

    RETURN True;
END;
$$;

COMMENT ON FUNCTION road_graph.copy_data_to_editing_session(_editing_session_id integer) IS 'Copy production data from the road_graph shema to the road_graph_editing schema corresponding to the given editing session ID.

The roads crossing the polygon of the editing session are copied, with all their edges, nodes and markers.
The nodes without edge located inside the polygon are also copied.';
