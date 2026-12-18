--
-- PostgreSQL database dump
--






SET statement_timeout = 0;
SET lock_timeout = 0;


SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;

SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

-- aa_before_geometry_insert_or_update()
CREATE FUNCTION road_graph.aa_before_geometry_insert_or_update() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    is_roundabout boolean;
    _road_type text;
BEGIN
    -- Trigger disabled by session variable
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
    THEN
        RETURN NEW;
    END IF;

    -- Do not modify the geometry if geom field has not been changed
    IF TG_OP = 'UPDATE' AND (
            ST_Equals(OLD.geom, NEW.geom)
            OR
            ST_Equals(NEW.geom, ST_ReducePrecision(NEW.geom, 0.10))
        )
    THEN
        RETURN NEW;
    END IF;

    -- Do not modifiy for roundabout, else we have weird aspect
    IF TG_TABLE_NAME = 'edges'
    THEN
        -- Get edge road
        SELECT INTO _road_type
            r.road_type
        FROM road_graph.roads AS r
        WHERE r.road_code = NEW.road_code
        ;
        IF _road_type = 'roundabout' THEN
            RETURN NEW;
        END IF;
    END IF;

    -- Reduce geometry precision
    NEW.geom = ST_ReducePrecision(NEW.geom, 0.10);

    RETURN NEW;
END;
$$;


-- FUNCTION aa_before_geometry_insert_or_update()
COMMENT ON FUNCTION road_graph.aa_before_geometry_insert_or_update() IS 'Fonction qui arrondit la précision des coordonnées à 0.1 soit 10cm si ce n''est pas déjà fait
lors d''une création ou d''une modification de géométrie.
Elle est préfixée par aa_ pour être lancée avant les autres trigger,
car l''ordre alphabétique compte.
';


-- aa_before_record_insert_or_update()
CREATE FUNCTION road_graph.aa_before_record_insert_or_update() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    -- Trigger disabled by session variable
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
    THEN
        RETURN NEW;
    END IF;

    -- Update values
    IF TG_OP = 'INSERT' THEN
        NEW.created_at = now()::timestamp(0) without time zone;
    END IF;
    NEW.updated_at = now()::timestamp(0) without time zone;

    RETURN NEW;
END;
$$;


-- FUNCTION aa_before_record_insert_or_update()
COMMENT ON FUNCTION road_graph.aa_before_record_insert_or_update() IS 'Set the created_at and updated_at fields';


-- add_managed_object_reference_fields(text, text, boolean)
CREATE FUNCTION road_graph.add_managed_object_reference_fields(_schema_name text, _table_name text, _add_optional_fields boolean DEFAULT true) RETURNS TABLE(field_name text, field_type text, field_status text)
    LANGUAGE plpgsql
    AS $$
DECLARE
    table_regclass regclass;
    _geometry_type text;
    field record;
    existing_type text;
BEGIN
    -- Check the table exists
    table_regclass = to_regclass(format('%I.%I', _schema_name, _table_name));
    IF table_regclass IS NULL THEN
        field_status = 'table not found';
        RETURN NEXT;
        RETURN;
    END IF;

    -- Get the geometry type from the managed objects table if the table is registered,
    -- or else from the geometry column geom
    SELECT INTO _geometry_type
        lower(o.geometry_type)
    FROM road_graph.managed_objects AS o
    WHERE o.schema_name = _schema_name
    AND o.table_name = _table_name
    LIMIT 1
    ;
    IF _geometry_type IS NULL THEN
        SELECT INTO _geometry_type
            lower(g.type)
        FROM geometry_columns AS g
        WHERE g.f_table_schema = _schema_name
        AND g.f_table_name = _table_name
        AND g.f_geometry_column = 'geom'
        LIMIT 1
        ;
    END IF;
    IF _geometry_type IS NULL THEN
        field_status = 'geom column not found';
        RETURN NEXT;
        RETURN;
    END IF;
    IF _geometry_type NOT IN ('point', 'linestring', 'multilinestring') THEN
        field_status = format('geometry type not supported: %s', _geometry_type);
        RETURN NEXT;
        RETURN;
    END IF;

    -- Add the reference fields depending on the geometry type
    FOR field IN
        SELECT f.name, f.type
        FROM (
            VALUES
            -- name, type, geometry type, required, position
            ('road_code', 'text', 'all', True, 1),
            ('marker_code', 'integer', 'point', True, 2),
            ('abscissa', 'real', 'point', True, 3),
            ('cumulative', 'real', 'point', False, 4),
            ('start_marker_code', 'integer', 'line', True, 5),
            ('start_abscissa', 'real', 'line', True, 6),
            ('start_cumulative', 'real', 'line', False, 7),
            ('end_marker_code', 'integer', 'line', True, 8),
            ('end_abscissa', 'real', 'line', True, 9),
            ('end_cumulative', 'real', 'line', False, 10),
            ('offset', 'real', 'all', False, 11),
            ('side', 'text', 'all', False, 12)
        ) AS f(name, type, geometry, required, position)
        WHERE f.geometry IN ('all', CASE WHEN _geometry_type = 'point' THEN 'point' ELSE 'line' END)
        AND (f.required OR _add_optional_fields)
        ORDER BY f.position
    LOOP
        field_name = field.name;
        field_type = field.type;

        -- Check if the field already exists
        SELECT INTO existing_type
            format_type(a.atttypid, a.atttypmod)
        FROM pg_attribute AS a
        WHERE a.attrelid = table_regclass
        AND a.attname = field.name
        AND a.attnum > 0
        AND NOT a.attisdropped
        ;

        IF existing_type IS NULL THEN
            EXECUTE format(
                'ALTER TABLE %I.%I ADD COLUMN %I %s',
                _schema_name, _table_name, field.name, field.type
            );
            field_status = 'added';
        ELSIF existing_type = field.type THEN
            field_status = 'already exists';
        ELSE
            -- Do not modify an existing field with another type
            field_status = format('already exists with the type %s', existing_type);
        END IF;
        RETURN NEXT;
    END LOOP;

    RETURN;
END;
$$;


-- FUNCTION add_managed_object_reference_fields(_schema_name text, _table_name text, _add_optional_fields boolean)
COMMENT ON FUNCTION road_graph.add_managed_object_reference_fields(_schema_name text, _table_name text, _add_optional_fields boolean) IS 'Add the reference fields needed by the managed objects functions to the given table, depending on its geometry type.
The geometry type is read from the table road_graph.managed_objects if the table is registered, or else from its geometry column geom.
* all the geometry types: road_code (text), and the optional fields offset (real) and side (text),
* point: marker_code (integer), abscissa (real), and the optional field cumulative (real),
* linestring and multilinestring: start_marker_code, end_marker_code (integer), start_abscissa, end_abscissa (real),
  and the optional fields start_cumulative, end_cumulative (real).
The optional fields are added only if the parameter _add_optional_fields is True (default).
The existing fields are not modified. The function returns one line per field with its name, type and status:
added, already exists, or already exists with the type of the existing field.
If the fields cannot be added, it returns one line with the status: table not found, geom column not found,
or geometry type not supported.';


-- add_managed_objects_triggers()
CREATE FUNCTION road_graph.add_managed_objects_triggers() RETURNS TABLE(schema_name text, table_name text, trigger_name text, trigger_status text)
    LANGUAGE plpgsql
    AS $_$
DECLARE
    managed_object record;
    table_regclass regclass;
BEGIN
    FOR managed_object IN
        SELECT o.schema_name, o.table_name, o.geometry_type, o.add_trigger_on_geom_change
        FROM road_graph.managed_objects AS o
        ORDER BY o.id
    LOOP
        schema_name = managed_object.schema_name;
        table_name = managed_object.table_name;
        trigger_name = NULL;

        -- Only add the triggers if it has been asked for this table
        IF NOT managed_object.add_trigger_on_geom_change THEN
            trigger_status = 'not requested';
            RETURN NEXT;
            CONTINUE;
        END IF;

        -- Check the table exists
        table_regclass = to_regclass(format('%I.%I', schema_name, table_name));
        IF table_regclass IS NULL THEN
            trigger_status = 'table not found';
            RETURN NEXT;
            CONTINUE;
        END IF;

        -- Check the table has a geom column, used by the triggers
        IF NOT EXISTS (
            SELECT 1
            FROM pg_attribute AS a
            WHERE a.attrelid = table_regclass
            AND a.attname = 'geom'
            AND NOT a.attisdropped
        ) THEN
            trigger_status = 'geom column not found';
            RETURN NEXT;
            CONTINUE;
        END IF;

        -- Trigger calculating the references of the inserted or updated features
        -- It is not created again if it already exists
        trigger_name = 'trg_calculate_managed_object_references';
        IF EXISTS (
            SELECT 1
            FROM pg_trigger AS t
            WHERE t.tgrelid = table_regclass
            AND t.tgname = trigger_name
            AND NOT t.tgisinternal
        ) THEN
            trigger_status = 'already exists';
        ELSE
            EXECUTE format(
                $SQL$
                CREATE TRIGGER trg_calculate_managed_object_references
                BEFORE INSERT OR UPDATE OF geom
                ON %1$I.%2$I
                FOR EACH ROW EXECUTE PROCEDURE road_graph.calculate_managed_object_references();
                $SQL$,
                schema_name,
                table_name
            );
            trigger_status = 'created';
        END IF;
        RETURN NEXT;

        -- Trigger updating the lines connected to the updated line, only for the lines
        -- It is not created again if it already exists
        IF lower(managed_object.geometry_type) IN ('linestring', 'multilinestring') THEN
            trigger_name = 'trg_update_managed_object_linked_geometries';
            IF EXISTS (
                SELECT 1
                FROM pg_trigger AS t
                WHERE t.tgrelid = table_regclass
                AND t.tgname = trigger_name
                AND NOT t.tgisinternal
            ) THEN
                trigger_status = 'already exists';
            ELSE
                EXECUTE format(
                    $SQL$
                    CREATE TRIGGER trg_update_managed_object_linked_geometries
                    AFTER UPDATE OF geom
                    ON %1$I.%2$I
                    FOR EACH ROW EXECUTE PROCEDURE road_graph.update_managed_object_linked_geometries();
                    $SQL$,
                    schema_name,
                    table_name
                );
                trigger_status = 'created';
            END IF;
            RETURN NEXT;
        END IF;
    END LOOP;

    RETURN;
END;
$_$;


-- FUNCTION add_managed_objects_triggers()
COMMENT ON FUNCTION road_graph.add_managed_objects_triggers() IS 'Create the managed objects triggers on each table listed in road_graph.managed_objects
with the column add_trigger_on_geom_change set to True.

Each trigger is only created if it does not already exist:

* trg_calculate_managed_object_references, for all the geometry types:
  it calculates the references of the inserted or updated features
  with the function road_graph.calculate_managed_object_references,
* trg_update_managed_object_linked_geometries, only for the linestring and multilinestring tables:
  it updates the lines connected to an updated line
  with the function road_graph.update_managed_object_linked_geometries.

It returns one line per trigger with the schema name, table name, trigger name and trigger status:
created or already exists.

If no trigger can be created for a managed object, it returns one line with an empty trigger name
and the status: not requested, table not found or geom column not found.';


-- after_edge_delete()
CREATE FUNCTION road_graph.after_edge_delete() RETURNS trigger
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


-- FUNCTION after_edge_delete()
COMMENT ON FUNCTION road_graph.after_edge_delete() IS 'Lors de la suppression d''un tronçon, on supprime les Nodes qui étaient rattachés aux sommets amont et aval du tronçon,
uniquement si ces derniers ne sont plus rattachés à aucun autre tronçon.
On fusionne aussi les tronçons collés plus liés par les possibles noeuds supprimés
';


-- after_edge_insert_or_update()
CREATE FUNCTION road_graph.after_edge_insert_or_update() RETURNS trigger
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


-- FUNCTION after_edge_insert_or_update()
COMMENT ON FUNCTION road_graph.after_edge_insert_or_update() IS 'Multiples opérations lancées suite à la modification d''un troncon.
Déplacement du noeud initial et terminal liés si besoin.
Suppression des noeuds orphelins si besoin.
Création des noeuds non existants à l''intersection avec les autres edges
seulement pour les edges de même niveau
Quand les liens du tronçon ferment un anneau, le lien vers le tronçon partant du premier repère de la route est supprimé.
';


-- after_marker_insert_or_update_or_delete()
CREATE FUNCTION road_graph.after_marker_insert_or_update_or_delete() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    raise_notice text;
    is_roundabout boolean;
    edge_road record;
    initial_roundabout_node integer;
    update_edge_neighbours boolean;
    update_edge_references_result boolean;
BEGIN
    -- Trigger disabled by session variable
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
    THEN
        IF TG_OP = 'DELETE' THEN
            RETURN OLD;
        END IF;
        RETURN NEW;
    END IF;

    -- Get log level
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');

    -- Get edge road
    SELECT INTO edge_road
        r.*
    FROM road_graph.roads AS r
    WHERE r.road_code = Coalesce(NEW.road_code, OLD.road_code)
    ;
    IF edge_road.id IS NULL THEN
        RAISE EXCEPTION 'The road code given for this marker does not exist !';
    END IF;
    is_roundabout = (edge_road.road_type = 'roundabout');

    -- Check if only a marker 0 is used
    IF TG_OP != 'DELETE' AND is_roundabout AND NEW.code != 0 THEN
        RAISE EXCEPTION 'The value of the roundabout marker code must be 0 !';
    END IF;

    -- Update : Do nothing if geometry has not changed
    IF TG_OP = 'UPDATE' AND ST_Equals(NEW.geom, OLD.geom) THEN
        RETURN NEW;
    END IF;

    -- For roundabout, calculate edges previous and next ids
    -- anytime geometry is modified
    IF TG_OP != 'DELETE' AND is_roundabout
    THEN
        SELECT INTO initial_roundabout_node
            n.id
        FROM road_graph.nodes AS n
        WHERE ST_DWithin(n.geom, NEW.geom, 0.5)
        AND n.id IN (
            SELECT start_node FROM road_graph.edges WHERE road_code = edge_road.road_code
            UNION ALL
            SELECT end_node FROM road_graph.edges WHERE road_code = edge_road.road_code
        )
        ORDER BY n.id
        LIMIT 1;

        IF initial_roundabout_node IS NOT NULL
        THEN
            SELECT INTO update_edge_neighbours
                road_graph.update_road_edges_neighbours(
                    NEW.road_code,
                    initial_roundabout_node
                )
            ;
        ELSE
        -- force inserted or updated roundabout marker
        -- to be on top of a roundabout edge node
            RAISE EXCEPTION 'The marker must be positionned at the start node of an existing roundabout edge !';
        END IF;
    END IF;

    -- INSERT OR UPDATE - Update road references
    IF TG_OP != 'DELETE'
        AND road_graph.get_current_setting('road.graph.edge.ref.calc.disabled', 'no') = 'no'
    THEN
        IF raise_notice IN ('info', 'debug') THEN
            RAISE NOTICE '% AFTER MARKER % N° %, update all road % edges references: %',
                REPEAT('    ', pg_trigger_depth()::INTEGER), TG_OP, NEW.id,
                NEW.road_code,
                update_edge_references_result::text
            ;
        END IF;
        -- Only from the edge closest to the marker, or to its old position on the same road,
        -- or from the previous edge of this edge, whose end point can be at the marker.
        -- All the edges of a roundabout are updated: their order starts at the marker
        SELECT INTO update_edge_references_result
            road_graph.update_edge_references(
                NEW.road_code,
                NULL,
                CASE WHEN is_roundabout THEN NULL ELSE ARRAY(
                    SELECT unnest(ARRAY[c.id, c.previous_edge_id])
                    FROM unnest(ARRAY[
                        NEW.geom,
                        CASE WHEN TG_OP = 'UPDATE' AND OLD.road_code = NEW.road_code THEN OLD.geom END
                    ]) AS p(geom)
                    CROSS JOIN LATERAL (
                        SELECT e.id, e.previous_edge_id
                        FROM road_graph.edges AS e
                        WHERE e.road_code = NEW.road_code
                        AND ST_DWithin(e.geom, p.geom, 50)
                        ORDER BY ST_Distance(e.geom, p.geom), e.id
                        LIMIT 1
                    ) AS c
                    WHERE p.geom IS NOT NULL
                ) END
            )
        ;
    END IF;

    -- Also update old road if marker road has changed
    IF (
        (TG_OP = 'UPDATE' AND NEW.road_code != OLD.road_code)
            OR (TG_OP = 'DELETE')
        )
        AND road_graph.get_current_setting('road.graph.edge.ref.calc.disabled', 'no') = 'no'
    THEN
        IF raise_notice IN ('info', 'debug') THEN
            RAISE NOTICE '% AFTER MARKER % N° %, update all road % edges references: %',
                REPEAT('    ', pg_trigger_depth()::INTEGER), TG_OP, OLD.id,
                OLD.road_code,
                update_edge_references_result::text
            ;
        END IF;
        -- Only from the edge closest to the old position of the marker, or from its previous edge.
        -- The OLD road can be a roundabout: in this case, all its edges are updated
        SELECT INTO update_edge_references_result
            road_graph.update_edge_references(
                OLD.road_code,
                NULL,
                CASE WHEN (SELECT r.road_type FROM road_graph.roads AS r WHERE r.road_code = OLD.road_code) = 'roundabout'
                THEN NULL ELSE ARRAY(
                    SELECT unnest(ARRAY[c.id, c.previous_edge_id])
                    FROM (
                        SELECT e.id, e.previous_edge_id
                        FROM road_graph.edges AS e
                        WHERE e.road_code = OLD.road_code
                        AND ST_DWithin(e.geom, OLD.geom, 50)
                        ORDER BY ST_Distance(e.geom, OLD.geom), e.id
                        LIMIT 1
                    ) AS c
                ) END
            )
        ;
    END IF;

    IF TG_OP IN ('INSERT', 'UPDATE') THEN
        RETURN NEW;
    ELSE
        RETURN OLD;
    END IF;
END;
$$;


-- FUNCTION after_marker_insert_or_update_or_delete()
COMMENT ON FUNCTION road_graph.after_marker_insert_or_update_or_delete() IS 'Update road edges references after a marker has been created, updated or deleted.

Only the edges downstream of the edge closest to the marker, or to its old position, are updated.';


-- after_node_insert_or_update()
CREATE FUNCTION road_graph.after_node_insert_or_update() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    edge_under_node record;
    id_new_edge integer;
    raise_notice text;
    is_edge_extremity boolean;
    attached_edge_ids integer[];
BEGIN
    -- Trigger disabled by session variable
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
    THEN
        RETURN NEW;
    END IF;

    -- Check if we must log
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');

    -- Check if the node is the start or end node of an edge being created or moved
    -- (see before_edge_insert_or_update and after_edge_insert_or_update)
    -- The variable is reset at once, so that it is not used by the cascading changes
    is_edge_extremity = (road_graph.get_current_setting('road.graph.node.edge.extremity', 'no') = 'yes');
    SET LOCAL road.graph.node.edge.extremity = 'no';

    -- Do nothing if geometry has not changed
    -- except road.graph.edge.update.touching.node equals yes
    IF
        TG_OP = 'UPDATE'
        AND ST_Equals(NEW.geom, OLD.geom)
        AND road_graph.get_current_setting('road.graph.edge.update.touching.node', 'no') = 'no'
    THEN
        IF raise_notice IN ('info', 'debug') THEN
            RAISE NOTICE '% AFTER node % n° %, OLD & NEW geometries are equal, return',
                repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id
            ;
        END IF;
        RETURN NEW;
    END IF;

    -- Update all upstream edges referenced ids.
    -- The edges of another node less than 50 cm from this node are attached to this node:
    -- the two nodes are merged. The ids of the attached edges are kept
    WITH attached AS (
        UPDATE road_graph.edges AS t
        SET start_node = NEW.id
        WHERE ST_DWithin(NEW.geom, ST_StartPoint(t.geom), 0.50)
        AND start_node != NEW.id
        RETURNING t.id
    )
    SELECT array_agg(a.id)
    INTO attached_edge_ids
    FROM attached AS a
    ;

    -- Update all downstream edges referenced ids
    WITH attached AS (
        UPDATE road_graph.edges AS t
        SET end_node = NEW.id
        WHERE ST_DWithin(NEW.geom, ST_EndPoint(t.geom), 0.50)
        AND end_node != NEW.id
        RETURNING t.id
    )
    SELECT Coalesce(attached_edge_ids, '{}') || Coalesce(array_agg(a.id), '{}')
    INTO attached_edge_ids
    FROM attached AS a
    ;

    -- Update geometry of all upstream edges linked to the node
    -- We replace the first edge node by the node NEW geometry
    -- We deactivate the creation of crossing nodes for these updated edges
    SET LOCAL road.graph.edge.crossing.node.creation.pending = 'yes';
    UPDATE road_graph.edges AS t
    SET geom = ST_SetPoint(geom, 0, NEW.geom)
    WHERE TRUE
    AND start_node = NEW.id
    AND NOT ST_Intersects(ST_StartPoint(geom), NEW.geom)
    ;
    SET LOCAL road.graph.edge.crossing.node.creation.pending = 'no';

    -- Update geometry of all downstream edges linked to the node
    -- We replace the last edge node but the node NEW geometry
    -- We deactivate the creation of crossing nodes for these updated edges
    SET LOCAL road.graph.edge.crossing.node.creation.pending = 'yes';
    UPDATE road_graph.edges AS t
    SET geom = ST_SetPoint(geom, ST_NPoints(geom) - 1, NEW.geom)
    WHERE True
    AND end_node = NEW.id
    AND NOT ST_Intersects(ST_EndPoint(geom), NEW.geom)
    ;
    SET LOCAL road.graph.edge.crossing.node.creation.pending = 'no';

    -- Delete the edges which now start and end at this node, and did not before:
    -- for example the edge between this node and the merged node
    IF cardinality(attached_edge_ids) > 0 THEN
        DELETE FROM road_graph.edges AS t
        WHERE t.id = ANY(attached_edge_ids)
        AND t.start_node = NEW.id
        AND t.end_node = NEW.id
        ;
    END IF;

    -- Split edges under the node if needed
    FOR edge_under_node IN
        SELECT
            -- we must pass all the fields
            -- to be able to copy/paste attributes data from the original edge
            -- when spliting it
            t.*
        FROM road_graph.edges AS t
        WHERE True
        -- Do not split the edges having the value True in no_intersection_cutting,
        -- except if the node is the extremity of an edge being created or moved
        -- (for example a new access road arriving in the middle of a highway edge)
        AND (
            NOT Coalesce(t.no_intersection_cutting, False)
            OR is_edge_extremity
        )
        -- edge is close to the node
        AND ST_DWithin(t.geom, NEW.geom, 0.50)
        -- but node is far enough from the start and end points
        AND NOT ST_DWithin(ST_StartPoint(t.geom), NEW.geom, 0.50)
        AND NOT ST_DWithin(ST_EndPoint(t.geom), NEW.geom, 0.50)
        ORDER BY t.geom <-> NEW.geom
    LOOP
        IF edge_under_node.id IS NOT NULL THEN
            IF raise_notice IN ('info', 'debug') THEN
                RAISE NOTICE '% AFTER NODE % n° % %, found nearby edge % -> should split it',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, ST_AsText(NEW.geom), edge_under_node.id
                ;
            END IF;
            IF raise_notice IN ('debug') THEN
                RAISE NOTICE 'EDGE TO BE SPLIT';
                RAISE NOTICE '%', to_json(edge_under_node);
            END IF;

            SELECT INTO id_new_edge
                split_edge_by_node
            FROM road_graph.split_edge_by_node(
                -- edge
                edge_under_node,
                -- node
                NEW,
                -- minimum distance from line
                0.50::real,
                -- maximum distance from start & end points
                0.50::real
            );

            IF raise_notice IN ('info', 'debug') THEN
                RAISE NOTICE '% AFTER NODE % n° % %, New edge created from split: %',
                    repeat('    ', pg_trigger_depth()::integer), TG_OP, NEW.id, ST_AsText(NEW.geom), id_new_edge
                ;
            END IF;
        END IF;
    END LOOP;

    RETURN NEW;
END;
$$;


-- FUNCTION after_node_insert_or_update()
COMMENT ON FUNCTION road_graph.after_node_insert_or_update() IS '1. Lors d''une création de Node (automatique via une action sur les tronçons) ou de la modification de la position d''un Node
(donc lorsque la géométrie change), on met à jour la géométrie des tronçons dont un des sommets (amont ou aval) est rattaché à ce Node,
et on renseigne les champs start_node et end_node (id des Nodes amont et aval) des tronçons concernés.

2. Lors de la création ou d''une modification de la géométrie d''un tronçon,
si un des sommets (amont ou aval) du tronçon accroche le segment d''un tronçon existant :
Ce tronçon existant est coupé en deux (la géométrie du tronçon A est tronquée, un nouveau tronçon B est créé, on récupère les attributs du tronçon A dans le tronçon B).
Rq :
- La fonction split_edge_by_node a été créée et est appelée à cet effet
- La création du Node à cette nouvelle intersection est gérée séparément dans un trigger sur les tronçons

3. Les extrémités des tronçons d''un autre Node situé à moins de 50 cm sont rattachées à ce Node : les deux Nodes sont fusionnés.
Les tronçons qui commencent et finissent alors à ce Node, par exemple le tronçon qui reliait les deux Nodes, sont supprimés.
';


-- before_edge_insert_or_update()
CREATE FUNCTION road_graph.before_edge_insert_or_update() RETURNS trigger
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


-- FUNCTION before_edge_insert_or_update()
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


-- before_editing_sessions_update()
CREATE FUNCTION road_graph.before_editing_sessions_update() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN

    -- Geometry must not be updated if the status is not created
    -- Test the status before the update: it could be set back to created in the same query.
    -- ST_Equals returns NULL if one of the geometries is NULL: test them before
    IF OLD."status" != 'created'
        AND (
            (OLD.geom IS NULL) != (NEW.geom IS NULL)
            OR NOT ST_Equals(OLD.geom, NEW.geom)
        )
    THEN
        RAISE EXCEPTION 'The geometry of the editing session cannot be updated after data has been cloned or edited !';
    END IF;

    RETURN NEW;
END;
$$;


-- FUNCTION before_editing_sessions_update()
COMMENT ON FUNCTION road_graph.before_editing_sessions_update() IS 'Prevent from updating an editing session geometry if its status is not created, which means that data has been cloned into the road_graph_editing schema';


-- before_node_delete()
CREATE FUNCTION road_graph.before_node_delete() RETURNS trigger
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


-- FUNCTION before_node_delete()
COMMENT ON FUNCTION road_graph.before_node_delete() IS 'When a node is deleted, we update all the edges linked to it to keep the graph consistent.
We also merge edges if the deleted node was between two edges.
A node used by roads which have not been copied into the editing session is kept (see is_node_used_by_other_roads):
an exception is raised if the user deletes it.
';


-- build_road_cached_objects(text)
CREATE FUNCTION road_graph.build_road_cached_objects(_road_code text) RETURNS boolean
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


-- FUNCTION build_road_cached_objects(_road_code text)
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


-- calculate_managed_object_references()
CREATE FUNCTION road_graph.calculate_managed_object_references() RETURNS trigger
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


-- check_graph(text[], text[], jsonb)
CREATE FUNCTION road_graph.check_graph(_checks text[] DEFAULT NULL::text[], _road_codes text[] DEFAULT NULL::text[], _options jsonb DEFAULT NULL::jsonb) RETURNS TABLE(id integer, check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    SET search_path TO 'public'
    SET jit TO 'off'
    AS $_$
DECLARE
    unknown_checks text[];
    graph_check record;
    sql_text text;
    issues_count integer = 0;
    check_issues_count integer;
BEGIN
    -- Check the given check codes
    -- The checks are always read from the production schema, where the administrator sets their options
    SELECT array_agg(c ORDER BY c)
    INTO unknown_checks
    FROM unnest(_checks) AS c
    WHERE c NOT IN (
        SELECT g.code
        FROM "road_graph".glossary_graph_check AS g
    );
    IF unknown_checks IS NOT NULL THEN
        RAISE EXCEPTION 'Unknown road graph checks: %', array_to_string(unknown_checks, ', ');
    END IF;

    -- Run each requested check, or all the active checks if none is given
    FOR graph_check IN
        SELECT g.*
        FROM "road_graph".glossary_graph_check AS g
        WHERE (_checks IS NULL AND g.is_active) OR g.code = ANY(_checks)
        ORDER BY g.code
    LOOP
        -- The function of the check must exist
        -- The schema of the function is replaced when the function is installed in the editing schema
        IF to_regproc('road_graph.' || quote_ident(graph_check.function_name)) IS NULL THEN
            RAISE EXCEPTION 'The function % of the road graph check % does not exist',
                graph_check.function_name, graph_check.code;
        END IF;

        -- Return the issues found by the check, with a unique id following the ids of the previous checks
        -- The check function gets the road codes, and its options:
        -- the default options of the check, overridden by the given options
        sql_text = format(
            'SELECT ($3 + row_number() OVER ())::integer, i.* FROM road_graph.%I($1, $2) AS i',
            graph_check.function_name
        );
        RETURN QUERY EXECUTE sql_text
        USING
            _road_codes,
            graph_check.default_options || Coalesce(_options->graph_check.code, '{}'::jsonb),
            issues_count;
        GET DIAGNOSTICS check_issues_count = ROW_COUNT;
        issues_count = issues_count + check_issues_count;
    END LOOP;

    RETURN;
END;
$_$;


-- FUNCTION check_graph(_checks text[], _road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph(_checks text[], _road_codes text[], _options jsonb) IS 'Run the checks of the road graph and return one line per issue found.

The checks are listed in the table glossary_graph_check of the production schema.
All the active checks are run if _checks is NULL, and all the roads are checked if _road_codes is NULL.
The parameter _options overrides the default options of the checks stored in this table,
with the check code as key: {"G02": {"tolerance": 2}}.

Each line gives the check code and title, the severity (error or warning), the road code,
the ids of the edges, nodes and markers concerned, some details, the action which can fix the issue
with its parameters (NULL if the issue must be fixed manually), a point locating the issue (geom)
and, if useful, a line showing it (geom_detail).

The function can be run on the production schema or on the editing schema: road_graph_editing.check_graph()
checks the data of the editing session. The issues must be fixed in an editing session, with the function fix_graph_issue.';


-- check_graph_close_nodes(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_close_nodes(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between two nodes
    tolerance real = Coalesce((_options->>'tolerance')::real, 1.0);
BEGIN
    RETURN QUERY
    WITH
    -- Pairs of close nodes, not linked by an edge: a short edge is found by another check.
    -- The pairs are found in the nodes table, to use its spatial index
    close_nodes AS (
        SELECT a.id AS a_id, b.id AS b_id, a.geom AS a_geom, b.geom AS b_geom
        FROM road_graph.nodes AS a
        JOIN road_graph.nodes AS b
            ON a.id < b.id
            AND ST_DWithin(a.geom, b.geom, tolerance)
        WHERE NOT EXISTS (
            SELECT 1
            FROM road_graph.edges AS e
            WHERE (e.start_node = a.id AND e.end_node = b.id)
            OR (e.start_node = b.id AND e.end_node = a.id)
        )
    ),
    -- Edges and road codes of the nodes of the pairs
    pairs AS (
        SELECT
            c.*,
            Coalesce(ae.edge_ids, '{}') AS a_edge_ids, Coalesce(be.edge_ids, '{}') AS b_edge_ids,
            Coalesce(ae.road_codes, '{}') || Coalesce(be.road_codes, '{}') AS pair_road_codes
        FROM close_nodes AS c
        CROSS JOIN LATERAL (
            SELECT array_agg(e.id ORDER BY e.id) AS edge_ids, array_agg(DISTINCT e.road_code) AS road_codes
            FROM road_graph.edges AS e
            WHERE c.a_id IN (e.start_node, e.end_node)
        ) AS ae
        CROSS JOIN LATERAL (
            SELECT array_agg(e.id ORDER BY e.id) AS edge_ids, array_agg(DISTINCT e.road_code) AS road_codes
            FROM road_graph.edges AS e
            WHERE c.b_id IN (e.start_node, e.end_node)
        ) AS be
    ),
    -- Node to keep: the node with the most edges, so that the fewest edges are moved,
    -- or else the node with the lowest id (the first node of the pair), i.e. the oldest node
    issues AS (
        SELECT
            p.*,
            CASE WHEN keep_a THEN p.a_id ELSE p.b_id END AS keep_id,
            CASE WHEN keep_a THEN p.a_geom ELSE p.b_geom END AS keep_geom,
            CASE WHEN keep_a THEN p.b_id ELSE p.a_id END AS remove_id,
            CASE WHEN keep_a THEN p.b_geom ELSE p.a_geom END AS remove_geom,
            -- Road code of the issue: the first road code of the edges of the two nodes
            (SELECT min(c) FROM unnest(p.pair_road_codes) AS c) AS issue_road_code
        FROM pairs AS p,
        LATERAL (SELECT cardinality(p.a_edge_ids) >= cardinality(p.b_edge_ids) AS keep_a) AS k
        WHERE _road_codes IS NULL OR p.pair_road_codes && _road_codes
    )
    SELECT
        'G03'::text,
        'Nodes close to each other'::text,
        'error'::text,
        i.issue_road_code,
        (SELECT array_agg(DISTINCT x ORDER BY x) FROM unnest(i.a_edge_ids || i.b_edge_ids) AS x),
        ARRAY[i.keep_id, i.remove_id],
        NULL::integer[],
        jsonb_build_object(
            'road_codes', (SELECT jsonb_agg(DISTINCT c ORDER BY c) FROM unnest(i.pair_road_codes) AS c),
            'distance', round(ST_Distance(i.a_geom, i.b_geom)::numeric, 2)
        ),
        'merge_nodes'::text,
        jsonb_build_object(
            'keep_node_id', i.keep_id,
            'remove_node_id', i.remove_id
        ),
        i.keep_geom,
        CASE WHEN ST_Equals(i.a_geom, i.b_geom) THEN NULL ELSE ST_MakeLine(i.remove_geom, i.keep_geom) END
    FROM issues AS i
    ORDER BY i.issue_road_code, i.a_id, i.b_id
    ;
END;
$$;


-- FUNCTION check_graph_close_nodes(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_close_nodes(_road_codes text[], _options jsonb) IS 'Check G03 run by the function check_graph: find the nodes close to each other, which should be the same node.

An issue is returned for each pair of nodes less than the tolerance from each other: option tolerance, 1 m by default.
The nodes linked by an edge are ignored: this edge is very short, and is found by another check.

The node to keep is the node with the most edges, so that the fewest edges are moved,
or else the node with the lowest id, i.e. the oldest node: it is the first node of node_ids,
and the point of the issue. The details give the road codes of the edges of the two nodes, and the distance.
The issue can be fixed with the action merge_nodes, which moves the edges of the other node to the node to keep.';


-- check_graph_crossing_edges(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_crossing_edges(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Distance used by the triggers to split an edge by a node, and to reuse an existing node
    tolerance real = 0.50;
    -- Action fixing the edges crossing each other, chosen by the administrator: NULL by default,
    -- since they may be on a bridge. The edges touching each other are always cut
    crossing_fix_action text = Nullif(_options->>'crossing_fix_action', '');
BEGIN
    IF crossing_fix_action NOT IN ('cut_edges', 'mark_as_bridge') THEN
        RAISE EXCEPTION
            'The option crossing_fix_action of the check G01 must be cut_edges or mark_as_bridge, not %',
            crossing_fix_action;
    END IF;

    RETURN QUERY
    WITH
    -- Points where two edges cross or touch each other.
    -- The edges which must not be cut, for example on a bridge, are ignored
    crossings AS (
        SELECT
            a.id AS a_id, b.id AS b_id,
            a.road_code AS a_road_code, b.road_code AS b_road_code,
            a.geom AS a_geom, b.geom AS b_geom,
            (ST_Dump(ST_CollectionExtract(ST_Intersection(a.geom, b.geom), 1))).geom AS point
        FROM road_graph.edges AS a
        JOIN road_graph.edges AS b
            ON a.id < b.id
            AND ST_Intersects(a.geom, b.geom)
        WHERE NOT Coalesce(a.no_intersection_cutting, False)
        AND NOT Coalesce(b.no_intersection_cutting, False)
        AND (
            _road_codes IS NULL
            OR a.road_code = ANY(_road_codes)
            OR b.road_code = ANY(_road_codes)
        )
    ),
    -- Is the point at the start or end of each edge
    ends AS (
        SELECT
            c.*,
            ST_DWithin(c.point, ST_StartPoint(c.a_geom), tolerance)
                OR ST_DWithin(c.point, ST_EndPoint(c.a_geom), tolerance) AS is_a_end,
            ST_DWithin(c.point, ST_StartPoint(c.b_geom), tolerance)
                OR ST_DWithin(c.point, ST_EndPoint(c.b_geom), tolerance) AS is_b_end
        FROM crossings AS c
    ),
    -- Keep the points which are not at the start or end of both edges:
    -- at least one of the edges must be split there.
    -- If the point is at the start or end of one edge, the edges touch each other: they are surely connected.
    -- Else they cross each other, maybe on a bridge
    issues AS (
        SELECT
            e.*,
            e.is_a_end OR e.is_b_end AS is_touching
        FROM ends AS e
        WHERE NOT (e.is_a_end AND e.is_b_end)
    ),
    -- Direction of each edge at the crossing point, from its points 1 m before and after,
    -- to get the angle between the edges: it helps to find the bridges
    directions AS (
        SELECT
            i.*,
            degrees(ST_Azimuth(
                ST_LineInterpolatePoint(i.a_geom, greatest(a.position - 1 / ST_Length(i.a_geom), 0)),
                ST_LineInterpolatePoint(i.a_geom, least(a.position + 1 / ST_Length(i.a_geom), 1))
            )) AS a_azimuth,
            degrees(ST_Azimuth(
                ST_LineInterpolatePoint(i.b_geom, greatest(b.position - 1 / ST_Length(i.b_geom), 0)),
                ST_LineInterpolatePoint(i.b_geom, least(b.position + 1 / ST_Length(i.b_geom), 1))
            )) AS b_azimuth
        FROM issues AS i,
        -- Position of the crossing point along each edge, from 0 to 1
        LATERAL (SELECT ST_LineLocatePoint(i.a_geom, i.point) AS position) AS a,
        LATERAL (SELECT ST_LineLocatePoint(i.b_geom, i.point) AS position) AS b
    )
    SELECT
        'G01'::text,
        'Crossing edges without node'::text,
        'error'::text,
        d.a_road_code,
        ARRAY[d.a_id, d.b_id],
        -- Existing node close to the crossing point, not used by the edges
        (
            SELECT array_agg(n.id ORDER BY n.id)
            FROM road_graph.nodes AS n
            WHERE ST_DWithin(n.geom, d.point, tolerance)
        ),
        NULL::integer[],
        jsonb_build_object(
            'crossing_type', CASE WHEN d.is_touching THEN 'touching' ELSE 'crossing' END,
            'road_codes', jsonb_build_array(d.a_road_code, d.b_road_code),
            'road_classes', jsonb_build_array(ra.road_class, rb.road_class),
            -- Angle between the two edges, from 0 (parallel) to 90 degrees (perpendicular)
            'angle', round((90 - abs(90 - mod((abs(d.a_azimuth - d.b_azimuth))::numeric, 180)))::numeric, 1)
        ),
        CASE WHEN d.is_touching THEN 'cut_edges' ELSE crossing_fix_action END,
        jsonb_build_object(
            'point', ST_AsEWKT(d.point),
            'edge_ids', jsonb_build_array(d.a_id, d.b_id)
        ),
        d.point,
        ST_Collect(d.a_geom, d.b_geom)
    FROM directions AS d
    LEFT JOIN road_graph.roads AS ra ON ra.road_code = d.a_road_code
    LEFT JOIN road_graph.roads AS rb ON rb.road_code = d.b_road_code
    ORDER BY d.a_road_code, d.a_id, d.b_id
    ;
END;
$$;


-- FUNCTION check_graph_crossing_edges(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_crossing_edges(_road_codes text[], _options jsonb) IS 'Check G01 run by the function check_graph: find the edges crossing each other without being split by a node.

An issue is returned for each crossing point which is not at the start or end point of both edges (50 cm tolerance,
like the triggers splitting the edges). The edges with the field no_intersection_cutting set to True,
for example on a bridge, are ignored.

The details give the crossing type, the road codes and classes of the two edges, and the angle between them,
which help to find the bridges:

* touching: the point is the start or end point of one of the edges, for example a road arriving on another road.
  The edges are surely connected: the fix action is cut_edges, which creates a node at the point and splits the edges,
* crossing: the edges cross each other, maybe on a bridge or in a tunnel. The fix action is given by the option
  crossing_fix_action of the check, NULL by default: it must be chosen for each issue, cut_edges if the roads
  are connected, or mark_as_bridge, which sets no_intersection_cutting to True for the edges.';


-- check_graph_duplicate_edges(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_duplicate_edges(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between the geometries of two duplicate edges
    tolerance real = Coalesce((_options->>'tolerance')::real, 0.5);
BEGIN
    RETURN QUERY
    WITH
    -- Pairs of edges with the same end nodes, in the same or the opposite direction,
    -- and with the same geometry, less than the tolerance from each other
    -- (two joins on the nodes instead of one with OR, to use the indexes)
    same_nodes AS (
        SELECT a.id AS kept_id, b.id AS duplicate_id, a.geom AS kept_geom, b.geom AS duplicate_geom
        FROM road_graph.edges AS a
        JOIN road_graph.edges AS b
            ON b.start_node = a.start_node AND b.end_node = a.end_node AND b.id > a.id
        WHERE (_road_codes IS NULL OR a.road_code = ANY(_road_codes) OR b.road_code = ANY(_road_codes))
        UNION ALL
        SELECT a.id, b.id, a.geom, b.geom
        FROM road_graph.edges AS a
        JOIN road_graph.edges AS b
            ON b.start_node = a.end_node AND b.end_node = a.start_node AND b.id > a.id
        WHERE (_road_codes IS NULL OR a.road_code = ANY(_road_codes) OR b.road_code = ANY(_road_codes))
    ),
    pairs AS (
        SELECT s.kept_id, s.duplicate_id
        FROM same_nodes AS s
        WHERE ST_HausdorffDistance(s.kept_geom, s.duplicate_geom) <= tolerance
    ),
    -- Each duplicate is attached to the edge with the lowest id among the edges it duplicates
    duplicates AS (
        SELECT p.duplicate_id, min(p.kept_id) AS kept_id
        FROM pairs AS p
        GROUP BY p.duplicate_id
    ),
    -- One issue per kept edge, with its duplicates
    issues AS (
        SELECT
            k.id AS kept_id, k.road_code, k.start_node, k.end_node, k.geom,
            array_agg(d.id ORDER BY d.id) AS duplicate_ids,
            array_agg(DISTINCT d.road_code ORDER BY d.road_code) AS duplicate_road_codes
        FROM duplicates AS u
        JOIN road_graph.edges AS k ON k.id = u.kept_id
        JOIN road_graph.edges AS d ON d.id = u.duplicate_id
        GROUP BY k.id, k.road_code, k.start_node, k.end_node, k.geom
    )
    SELECT
        'G12'::text,
        'Duplicate edges'::text,
        'error'::text,
        -- The road code of the issue, if all the edges have the same road
        CASE WHEN i.duplicate_road_codes = ARRAY[i.road_code] THEN i.road_code END,
        ARRAY[i.kept_id] || i.duplicate_ids,
        ARRAY[i.start_node, i.end_node],
        NULL::integer[],
        jsonb_build_object(
            'kept_edge_id', i.kept_id,
            'duplicate_edge_ids', i.duplicate_ids,
            'road_codes', (
                SELECT jsonb_agg(DISTINCT c ORDER BY c)
                FROM unnest(i.road_code || i.duplicate_road_codes) AS c
            ),
            'length', round(ST_Length(i.geom)::numeric, 2)
        ),
        -- The duplicates of another road must be checked manually, for example a common section drawn twice
        CASE WHEN i.duplicate_road_codes = ARRAY[i.road_code] THEN 'delete_duplicate_edges' END,
        CASE
            WHEN i.duplicate_road_codes = ARRAY[i.road_code] THEN jsonb_build_object(
                'edge_id', i.kept_id,
                'duplicate_edge_ids', i.duplicate_ids,
                'tolerance', tolerance
            )
        END,
        ST_LineInterpolatePoint(i.geom, 0.5),
        i.geom
    FROM issues AS i
    ORDER BY i.road_code, i.kept_id
    ;
END;
$$;


-- FUNCTION check_graph_duplicate_edges(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_duplicate_edges(_road_codes text[], _options jsonb) IS 'Check G12 run by the function check_graph: find the duplicate edges, for example after a copy of an edge.

Two edges are duplicates when they have the same end nodes, in the same or the opposite direction,
and the same geometry: their Hausdorff distance is less than the option tolerance (0.5 m by default).

An issue is returned for each kept edge, the edge with the lowest id, with its duplicates.
The details give the kept edge, the duplicate edges, their road codes and the length of the kept edge.

The issue can be fixed with the action delete_duplicate_edges, which deletes the duplicates.
The duplicates of another road have no fix action: they must be checked manually.';


-- check_graph_edge_links(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_edge_links(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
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


-- FUNCTION check_graph_edge_links(_road_codes text[], _options jsonb)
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


-- check_graph_first_marker(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_first_marker(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between the first marker and the start of the road to move the marker automatically
    tolerance real = Coalesce((_options->>'tolerance')::real, 1.0);
    -- Distance under which the marker is at the start of the road: the coordinates are rounded to 10 cm
    start_tolerance real = 0.05;
BEGIN
    RETURN QUERY
    WITH
    -- First marker of each road, except the roundabouts: the marker with the lowest code and abscissa,
    -- which can be virtual
    first_markers AS (
        SELECT DISTINCT ON (m.road_code)
            m.id, m.road_code, m.code, m.abscissa, m.is_virtual, m.geom
        FROM road_graph.markers AS m
        JOIN road_graph.roads AS r ON r.road_code = m.road_code
        WHERE r.road_type != 'roundabout'
        AND (_road_codes IS NULL OR m.road_code = ANY(_road_codes))
        ORDER BY m.road_code, m.code, m.abscissa, m.id
    ),
    -- First edge of each road: the edge without previous edge, with the lowest start cumulative
    first_edges AS (
        SELECT DISTINCT ON (e.road_code)
            e.id, e.road_code, e.geom, e.start_node, e.start_marker
        FROM road_graph.edges AS e
        WHERE _road_codes IS NULL OR e.road_code = ANY(_road_codes)
        ORDER BY e.road_code, (e.previous_edge_id IS NOT NULL), e.start_cumulative NULLS LAST, e.id
    ),
    -- First markers which are not at the start of the first edge of their road
    issues AS (
        SELECT
            m.id AS marker_id, m.road_code, m.code, m.abscissa, m.is_virtual, m.geom AS marker_geom,
            e.id AS edge_id, e.start_node, e.start_marker,
            ST_StartPoint(e.geom) AS start_point,
            ST_Distance(m.geom, ST_StartPoint(e.geom)) AS distance,
            -- Position of the marker along the first edge, from its start
            ST_LineLocatePoint(e.geom, m.geom) * ST_Length(e.geom) AS position
        FROM first_markers AS m
        JOIN first_edges AS e ON e.road_code = m.road_code
        WHERE NOT ST_DWithin(m.geom, ST_StartPoint(e.geom), start_tolerance)
    )
    SELECT
        'G10'::text,
        'First marker not at the start of the road'::text,
        -- The start of the first edge has no reference when the marker is after it
        CASE WHEN i.start_marker IS NULL THEN 'error' ELSE 'warning' END,
        i.road_code,
        ARRAY[i.edge_id],
        ARRAY[i.start_node],
        ARRAY[i.marker_id],
        jsonb_build_object(
            'marker_code', i.code,
            'marker_abscissa', i.abscissa,
            'is_virtual', i.is_virtual,
            'distance', round(i.distance::numeric, 2),
            'position_on_edge', round(i.position::numeric, 2),
            'has_start_reference', i.start_marker IS NOT NULL
        ),
        CASE WHEN i.distance <= tolerance THEN 'move_marker' ELSE NULL END,
        CASE
            WHEN i.distance <= tolerance THEN jsonb_build_object(
                'marker_id', i.marker_id,
                'edge_id', i.edge_id,
                'point', ST_AsEWKT(i.start_point)
            )
            ELSE NULL
        END,
        i.marker_geom,
        ST_MakeLine(i.marker_geom, i.start_point)
    FROM issues AS i
    ORDER BY i.road_code
    ;
END;
$$;


-- FUNCTION check_graph_first_marker(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_first_marker(_road_codes text[], _options jsonb) IS 'Check G10 run by the function check_graph: find the roads whose first marker is not at the start of the road.

The first marker of a road is the marker with the lowest code and abscissa: it is often the marker 0,
but it can be a virtual marker with a higher code. It must be at the start point of the first edge of the road,
the edge without previous edge. Else, when the marker is after the start point, the start of the road has no reference.
The roundabouts are ignored.

An issue is returned for each road whose first marker is more than 5 cm from the start of the road.
The severity is error if the start of the first edge has no reference, else warning.
The details give the code, abscissa and type of the marker, its distance to the start of the road,
its position along the first edge, and if the start of the first edge has a reference.

The issue can be fixed with the action move_marker, which moves the marker to the start of the road,
when it is less than the option tolerance from it (1 m by default). Else, the issue must be fixed manually.';


-- check_graph_markers_order(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_markers_order(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between a marker and the edges of its road
    marker_tolerance real = Coalesce((_options->>'marker_tolerance')::real, 50.0);
    -- Tolerance on the positions of the markers: two markers at the same point can have
    -- slightly different positions, for example at the end of an edge and at the start of the next edge
    position_tolerance real = 1.0;
    road record;
    -- Markers of the road, sorted by code and abscissa
    marker_ids_list integer[];
    marker_codes integer[];
    marker_abscissas real[];
    marker_virtuals boolean[];
    marker_geoms geometry[];
    marker_edge_ids integer[];
    marker_positions double precision[];
    marker_count integer;
    -- Longest sequence of markers in the order of their position, ending at each marker
    sequence_lengths integer[];
    previous_indexes integer[];
    best_index integer;
    in_order boolean[];
    -- Previous and next markers in the order of the road, around a marker out of this order
    previous_index integer;
    next_index integer;
    i integer;
    j integer;
BEGIN
    -- Roads with markers, except the roundabouts
    FOR road IN
        SELECT DISTINCT m.road_code
        FROM road_graph.markers AS m
        JOIN road_graph.roads AS r ON r.road_code = m.road_code
        WHERE r.road_type != 'roundabout'
        AND (_road_codes IS NULL OR m.road_code = ANY(_road_codes))
        ORDER BY m.road_code
    LOOP
        -- Markers of the road in the order of their code and abscissa, with their position along the road:
        -- the cumulative length at their closest edge of the road
        SELECT
            array_agg(x.id ORDER BY x.code, x.abscissa, x.id),
            array_agg(x.code ORDER BY x.code, x.abscissa, x.id),
            array_agg(x.abscissa ORDER BY x.code, x.abscissa, x.id),
            array_agg(x.is_virtual ORDER BY x.code, x.abscissa, x.id),
            array_agg(x.geom ORDER BY x.code, x.abscissa, x.id),
            array_agg(x.edge_id ORDER BY x.code, x.abscissa, x.id),
            array_agg(x.position ORDER BY x.code, x.abscissa, x.id)
        INTO
            marker_ids_list, marker_codes, marker_abscissas, marker_virtuals,
            marker_geoms, marker_edge_ids, marker_positions
        FROM (
            SELECT
                m.id, m.code, m.abscissa, m.is_virtual, m.geom,
                c.id AS edge_id, c.distance,
                c.start_cumulative + ST_LineLocatePoint(c.geom, m.geom) * ST_Length(c.geom) AS position
            FROM road_graph.markers AS m
            LEFT JOIN LATERAL (
                SELECT e.id, e.geom, e.start_cumulative, ST_Distance(e.geom, m.geom) AS distance
                FROM road_graph.edges AS e
                WHERE e.road_code = m.road_code
                AND ST_DWithin(e.geom, m.geom, marker_tolerance)
                ORDER BY ST_Distance(e.geom, m.geom), e.id
                LIMIT 1
            ) AS c ON True
            WHERE m.road_code = road.road_code
        ) AS x
        ;
        marker_count = cardinality(marker_ids_list);

        -- Longest sequence of markers whose positions increase with their code and abscissa:
        -- the markers out of this sequence are not in the order of the road
        sequence_lengths = array_fill(0, ARRAY[marker_count]);
        previous_indexes = array_fill(0, ARRAY[marker_count]);
        in_order = array_fill(False, ARRAY[marker_count]);
        best_index = 0;
        FOR i IN 1..marker_count LOOP
            CONTINUE WHEN marker_positions[i] IS NULL;
            sequence_lengths[i] = 1;
            FOR j IN 1..i - 1 LOOP
                IF marker_positions[j] IS NOT NULL
                    -- Two markers can be at the same position, for example a virtual marker
                    -- and the marker of the next code, with the same reference
                    AND marker_positions[j] <= marker_positions[i] + position_tolerance
                    AND sequence_lengths[j] + 1 > sequence_lengths[i]
                THEN
                    sequence_lengths[i] = sequence_lengths[j] + 1;
                    previous_indexes[i] = j;
                END IF;
            END LOOP;
            IF best_index = 0 OR sequence_lengths[i] > sequence_lengths[best_index] THEN
                best_index = i;
            END IF;
        END LOOP;
        i = best_index;
        WHILE i > 0 LOOP
            in_order[i] = True;
            i = previous_indexes[i];
        END LOOP;

        -- One issue for each marker far from the road, on an edge without reference,
        -- or out of the order of the road
        FOR i IN 1..marker_count LOOP
            CONTINUE WHEN in_order[i];
            previous_index = (SELECT k FROM generate_series(i - 1, 1, -1) AS k WHERE in_order[k] LIMIT 1);
            next_index = (SELECT k FROM generate_series(i + 1, marker_count) AS k WHERE in_order[k] LIMIT 1);
            check_code = 'G11';
            check_title = 'Markers not in the order of the road';
            severity = 'error';
            road_code = road.road_code;
            edge_ids = CASE WHEN marker_edge_ids[i] IS NULL THEN NULL ELSE ARRAY[marker_edge_ids[i]] END;
            node_ids = NULL;
            marker_ids = ARRAY[marker_ids_list[i]];
            details = jsonb_build_object(
                'issue_type', CASE
                    WHEN marker_edge_ids[i] IS NULL THEN 'far_from_road'
                    WHEN marker_positions[i] IS NULL THEN 'edge_without_reference'
                    ELSE 'order'
                END,
                'marker_code', marker_codes[i],
                'marker_abscissa', marker_abscissas[i],
                'is_virtual', marker_virtuals[i],
                'position', round(marker_positions[i]::numeric, 1),
                -- Previous and next markers by code which are in the order of the road
                'previous_marker_code', marker_codes[previous_index],
                'previous_marker_position', round(marker_positions[previous_index]::numeric, 1),
                'next_marker_code', marker_codes[next_index],
                'next_marker_position', round(marker_positions[next_index]::numeric, 1)
            );
            fix_action = NULL;
            fix_params = NULL;
            geom = marker_geoms[i];
            geom_detail = NULL;
            RETURN NEXT;
        END LOOP;
    END LOOP;
    RETURN;
END;
$$;


-- FUNCTION check_graph_markers_order(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_markers_order(_road_codes text[], _options jsonb) IS 'Check G11 run by the function check_graph: find the markers which are not in the order of their road.

The position of each marker along its road is the cumulative length of the road at its closest edge of the road,
less than the option marker_tolerance from it (50 m by default). Sorted by code and abscissa, the markers must be
in the order of their position: two markers can be at the same position (1 m tolerance). The longest sequence of markers in the order of the road is kept:
an issue is returned for each other marker. The roundabouts are ignored.
An issue is also returned for a marker far from its road, or whose closest edge has no reference.

The details give the type of issue (order, far_from_road or edge_without_reference), the code, abscissa,
type and position of the marker, and the code and position of the previous and next markers in the order of the road.
The issue must be fixed manually, by moving the marker or changing its code.';


-- check_graph_parallel_edges(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_parallel_edges(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between two parallel edges
    tolerance real = Coalesce((_options->>'tolerance')::real, 30.0);
    -- Minimum length along which the two edges are parallel
    min_length real = Coalesce((_options->>'min_length')::real, 10.0);
BEGIN
    RETURN QUERY
    WITH
    -- Pairs of edges of the same road less than the tolerance from each other, not connected by a node,
    -- and the parts of each edge less than the tolerance from the other edge.
    -- The roundabouts are ignored
    pairs AS (
        SELECT
            a.road_code, a.id AS a_id, b.id AS b_id, a.geom AS a_geom, b.geom AS b_geom,
            ST_Distance(a.geom, b.geom) AS distance,
            -- The parts are segmentized, to locate their points along the other edge
            ST_Segmentize(ST_Intersection(a.geom, ST_Buffer(b.geom, tolerance)), 2) AS a_part,
            ST_Segmentize(ST_Intersection(b.geom, ST_Buffer(a.geom, tolerance)), 2) AS b_part
        FROM road_graph.edges AS a
        JOIN road_graph.edges AS b
            ON b.road_code = a.road_code
            AND b.id > a.id
            AND ST_DWithin(a.geom, b.geom, tolerance)
        JOIN road_graph.roads AS r
            ON r.road_code = a.road_code
        WHERE r.road_type != 'roundabout'
        AND (_road_codes IS NULL OR a.road_code = ANY(_road_codes))
        AND NOT (ARRAY[a.start_node, a.end_node] && ARRAY[b.start_node, b.end_node])
    ),
    -- Length of the other edge along which each part runs: the parts of two edges which only approach
    -- each other, for example the edges of a road on both sides of a roundabout,
    -- run along a very short length of the other edge
    spans AS (
        SELECT
            p.*,
            (
                SELECT (max(ST_LineLocatePoint(p.b_geom, d.geom)) - min(ST_LineLocatePoint(p.b_geom, d.geom)))
                    * ST_Length(p.b_geom)
                FROM ST_DumpPoints(p.a_part) AS d
            ) AS a_span,
            (
                SELECT (max(ST_LineLocatePoint(p.a_geom, d.geom)) - min(ST_LineLocatePoint(p.a_geom, d.geom)))
                    * ST_Length(p.a_geom)
                FROM ST_DumpPoints(p.b_part) AS d
            ) AS b_span
        FROM pairs AS p
        WHERE ST_Length(p.a_part) >= min_length
        AND ST_Length(p.b_part) >= min_length
    )
    SELECT
        'G08'::text,
        'Parallel edges of the same road'::text,
        'warning'::text,
        s.road_code,
        ARRAY[s.a_id, s.b_id],
        NULL::integer[],
        NULL::integer[],
        jsonb_build_object(
            'distance', round(s.distance::numeric, 2),
            'parallel_length', round(least(s.a_span, s.b_span)::numeric, 1)
        ),
        NULL::text,
        NULL::jsonb,
        ST_ClosestPoint(s.a_geom, s.b_geom),
        ST_Collect(s.a_part, s.b_part)
    FROM spans AS s
    WHERE s.a_span >= min_length
    AND s.b_span >= min_length
    ORDER BY s.road_code, s.a_id, s.b_id
    ;
END;
$$;


-- FUNCTION check_graph_parallel_edges(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_parallel_edges(_road_codes text[], _options jsonb) IS 'Check G08 run by the function check_graph: find the edges of the same road running parallel to each other,
for example the two carriageways of a road using the same road code.

An issue is returned for each pair of edges of the same road, not connected by a node, which run along each other
less than the option tolerance from each other (30 m by default), along at least the option min_length (10 m by default).
The edges which only approach each other, for example on both sides of a roundabout, are ignored. The roundabouts are ignored.
The details give the distance between the edges and the length along which they are parallel.
The line of the issue shows the parallel parts of the edges.

The issue must be fixed manually, for example by giving another road code to one of the carriageways.';


-- check_graph_reversed_edges(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_reversed_edges(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between a marker and the edges of its road
    marker_tolerance real = Coalesce((_options->>'marker_tolerance')::real, 10.0);
BEGIN
    RETURN QUERY
    WITH RECURSIVE
    -- Edges of the checked roads
    road_edges AS MATERIALIZED (
        SELECT
            e.id, e.road_code, e.geom,
            ST_Length(e.geom) AS edge_length,
            r.road_type = 'roundabout' AS is_roundabout,
            -- Nodes of the start and end points of the edge.
            -- The geometry gives the direction of the edge: the start and end nodes
            -- may have not been swapped when the geometry has been reversed
            CASE WHEN ST_DWithin(ST_StartPoint(e.geom), sn.geom, 0.01) THEN e.start_node ELSE e.end_node END
                AS first_node,
            CASE WHEN ST_DWithin(ST_StartPoint(e.geom), sn.geom, 0.01) THEN e.end_node ELSE e.start_node END
                AS last_node
        FROM road_graph.edges AS e
        JOIN road_graph.roads AS r
            ON r.road_code = e.road_code
        JOIN road_graph.nodes AS sn
            ON sn.id = e.start_node
        WHERE (_road_codes IS NULL OR e.road_code = ANY(_road_codes))
        -- The loops cannot be in the opposite direction of their neighbours
        AND e.start_node != e.end_node
    ),
    -- Start and end points of the edges, with the number of edges of the road at their node
    edge_ends AS MATERIALIZED (
        SELECT
            x.*,
            count(*) OVER (PARTITION BY x.road_code, x.node_id) AS node_edge_count
        FROM (
            SELECT e.id, e.road_code, e.first_node AS node_id, True AS is_first
            FROM road_edges AS e
            UNION ALL
            SELECT e.id, e.road_code, e.last_node AS node_id, False AS is_first
            FROM road_edges AS e
        ) AS x
    ),
    -- Walks along the sequences of edges of a road following each other:
    -- two edges follow each other at a node where there are only these two edges of the road.
    -- A walk starts from an end of a sequence (a node with one edge or more than two edges of the road),
    -- and follows the next edges. Each edge is walked in its direction (is_forward) or not.
    -- The walk carries the road code and the length of the edge, to join the next edge directly
    walks AS (
        SELECT
            x.id AS walk_id, x.is_first AS is_walk_forward,
            x.id, x.road_code, e.edge_length, x.is_first AS is_forward,
            1 AS edge_order, 0::double precision AS start_position,
            -- Node by which the walk leaves the edge
            CASE WHEN x.is_first THEN e.last_node ELSE e.first_node END AS exit_node,
            ARRAY[x.id] AS walked_ids
        FROM edge_ends AS x
        JOIN road_edges AS e
            ON e.id = x.id
        WHERE x.node_edge_count != 2
        UNION ALL
        SELECT
            w.walk_id, w.is_walk_forward,
            n.id, n.road_code, e.edge_length, n.is_first,
            w.edge_order + 1,
            w.start_position + w.edge_length,
            CASE WHEN n.is_first THEN e.last_node ELSE e.first_node END,
            w.walked_ids || n.id
        FROM walks AS w
        JOIN edge_ends AS n
            ON n.road_code = w.road_code
            AND n.node_id = w.exit_node
            AND n.node_edge_count = 2
            AND n.id != w.id
        JOIN road_edges AS e
            ON e.id = n.id
        WHERE NOT n.id = ANY(w.walked_ids)
    ),
    -- Last edge of each walk
    walk_ends AS (
        SELECT
            w.walk_id, w.is_walk_forward,
            (array_agg(w.id ORDER BY w.edge_order DESC))[1] AS last_id
        FROM walks AS w
        GROUP BY w.walk_id, w.is_walk_forward
    ),
    -- Edges of each sequence. Each sequence is walked from its two ends: keep the walk starting
    -- from the edge with the lowest id, or for a sequence of one edge, the walk in the direction of the edge
    sequence_edges AS MATERIALIZED (
        SELECT
            w.walk_id AS sequence_id, w.id, w.is_forward, w.edge_order, w.start_position,
            e.road_code, e.geom, e.edge_length, e.is_roundabout
        FROM walks AS w
        JOIN walk_ends AS we
            ON we.walk_id = w.walk_id
            AND we.is_walk_forward = w.is_walk_forward
        JOIN road_edges AS e
            ON e.id = w.id
        WHERE we.walk_id < we.last_id
        OR (we.walk_id = we.last_id AND we.is_walk_forward)
    ),
    -- Position of the markers of the road along the sequences, in the direction of the walk,
    -- from their closest edge of the sequence. The markers of the roundabouts are not used
    marker_positions AS (
        SELECT
            se.sequence_id, m.id AS marker_id, m.code, m.abscissa,
            se.start_position + se.edge_length * CASE
                WHEN se.is_forward THEN ST_LineLocatePoint(se.geom, m.geom)
                ELSE 1 - ST_LineLocatePoint(se.geom, m.geom)
            END AS position
        FROM road_graph.markers AS m
        -- Closest edge of the road, found with the spatial index of the edges
        JOIN LATERAL (
            SELECT e.id
            FROM road_graph.edges AS e
            WHERE e.road_code = m.road_code
            AND ST_DWithin(e.geom, m.geom, marker_tolerance)
            ORDER BY ST_Distance(e.geom, m.geom), e.id
            LIMIT 1
        ) AS c ON True
        JOIN sequence_edges AS se
            ON se.id = c.id
            AND NOT se.is_roundabout
        WHERE _road_codes IS NULL OR m.road_code = ANY(_road_codes)
    ),
    -- Consecutive markers by code and abscissa: they must be in the direction of the road
    marker_pairs AS (
        SELECT
            p.sequence_id,
            p.position < lead(p.position) OVER w AS is_increasing,
            p.position > lead(p.position) OVER w AS is_decreasing
        FROM marker_positions AS p
        WINDOW w AS (PARTITION BY p.sequence_id ORDER BY p.code, p.abscissa)
    ),
    -- Number of consecutive markers in the direction of the walk, and in the opposite direction
    marker_votes AS (
        SELECT
            mp.sequence_id,
            count(*) FILTER (WHERE mp.is_increasing) AS increasing_count,
            count(*) FILTER (WHERE mp.is_decreasing) AS decreasing_count
        FROM marker_pairs AS mp
        GROUP BY mp.sequence_id
    ),
    -- Direction of each sequence: the direction of most of the consecutive markers,
    -- or else the direction of most of the length of the edges.
    -- The edges in the other direction are reversed
    sequence_directions AS (
        SELECT
            s.sequence_id,
            -- Number of consecutive markers in the direction of the road, and in the opposite direction
            greatest(Coalesce(v.increasing_count, 0), Coalesce(v.decreasing_count, 0)) AS increasing_count,
            least(Coalesce(v.increasing_count, 0), Coalesce(v.decreasing_count, 0)) AS decreasing_count,
            CASE
                WHEN Coalesce(v.increasing_count, 0) != Coalesce(v.decreasing_count, 0) THEN 'markers'
                ELSE 'neighbours'
            END AS reason,
            CASE
                WHEN Coalesce(v.increasing_count, 0) > Coalesce(v.decreasing_count, 0) THEN True
                WHEN Coalesce(v.increasing_count, 0) < Coalesce(v.decreasing_count, 0) THEN False
                -- Without markers, the walk is in the direction of the road
                -- if most of the length of the edges is in the direction of the walk
                ELSE s.forward_length >= s.backward_length
            END AS is_walk_in_road_direction
        FROM (
            SELECT
                se.sequence_id,
                Coalesce(sum(se.edge_length) FILTER (WHERE se.is_forward), 0) AS forward_length,
                Coalesce(sum(se.edge_length) FILTER (WHERE NOT se.is_forward), 0) AS backward_length
            FROM sequence_edges AS se
            GROUP BY se.sequence_id
        ) AS s
        LEFT JOIN marker_votes AS v
            ON v.sequence_id = s.sequence_id
    ),
    -- Reversed edges, and groups of consecutive reversed edges along each sequence: one issue for each group
    reversed_edges AS (
        SELECT
            se.*, d.reason, d.increasing_count, d.decreasing_count,
            -- Order of the edge in the direction of the road
            CASE WHEN d.is_walk_in_road_direction THEN se.edge_order ELSE - se.edge_order END AS road_order,
            se.edge_order - row_number() OVER (PARTITION BY se.sequence_id ORDER BY se.edge_order)
                AS group_number
        FROM sequence_edges AS se
        JOIN sequence_directions AS d
            ON d.sequence_id = se.sequence_id
        WHERE se.is_forward != d.is_walk_in_road_direction
    )
    SELECT
        'G05'::text,
        'Edges in the opposite direction of the road'::text,
        'error'::text,
        r.road_code,
        array_agg(r.id ORDER BY r.road_order),
        NULL::integer[],
        NULL::integer[],
        jsonb_build_object(
            'reason', min(r.reason),
            'edge_count', count(*),
            'length', round(sum(r.edge_length)::numeric, 1),
            'markers_in_road_direction', max(r.increasing_count),
            'markers_in_opposite_direction', max(r.decreasing_count)
        ),
        'reverse_edges'::text,
        jsonb_build_object('edge_ids', array_agg(r.id ORDER BY r.road_order)),
        ST_LineInterpolatePoint((array_agg(r.geom ORDER BY r.road_order))[1], 0.5),
        ST_LineMerge(ST_Collect(r.geom))
    FROM reversed_edges AS r
    GROUP BY r.road_code, r.sequence_id, r.group_number
    ORDER BY r.road_code, min(r.id)
    ;
END;
$$;


-- FUNCTION check_graph_reversed_edges(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_reversed_edges(_road_codes text[], _options jsonb) IS 'Check G05 run by the function check_graph: find the edges in the opposite direction of their road.

The edges of a road are grouped in sequences: two edges follow each other at a node where there are only
these two edges of the road. The direction of each sequence is given by the order of the markers of the road
located along it (less than the option marker_tolerance from it, 10 m by default), or else by the direction
of most of the length of its edges. The markers of the roundabouts are not used.
The direction of the edges is given by their geometry, not by their start and end nodes.

An issue is returned for each group of consecutive edges in the opposite direction of their sequence.
The details give the reason (markers or neighbours), the number of edges and their length,
and the number of consecutive markers in the direction of the road and in the opposite direction.
The issue can be fixed with the action reverse_edges, which reverses the geometry of the edges.';


-- check_graph_road_branches(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_road_branches(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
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


-- FUNCTION check_graph_road_branches(_road_codes text[], _options jsonb)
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


-- check_graph_short_edges(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_short_edges(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum length of a short edge
    min_length real = Coalesce((_options->>'min_length')::real, 3.0);
    -- Length of an edge reduced to a point: the coordinates are rounded to 10 cm
    zero_length real = 0.10;
BEGIN
    RETURN QUERY
    WITH
    -- Short edges, with the number of other edges at their start and end nodes
    short_edges AS (
        SELECT
            e.id, e.road_code, e.start_node, e.end_node, e.geom,
            ST_Length(e.geom) AS edge_length,
            (
                SELECT count(*)
                FROM road_graph.edges AS o
                WHERE o.id != e.id
                AND e.start_node IN (o.start_node, o.end_node)
            ) AS start_edge_count,
            (
                SELECT count(*)
                FROM road_graph.edges AS o
                WHERE o.id != e.id
                AND e.end_node IN (o.start_node, o.end_node)
            ) AS end_edge_count,
            (
                SELECT count(*)
                FROM road_graph.edges AS o
                WHERE o.road_code = e.road_code
            ) AS road_edge_count,
            -- The edges of the roundabouts, and the edges arriving at a roundabout or leaving it
            r.road_type = 'roundabout' OR EXISTS (
                SELECT 1
                FROM road_graph.edges AS o
                JOIN road_graph.roads AS ro ON ro.road_code = o.road_code
                WHERE ro.road_type = 'roundabout'
                AND o.id != e.id
                AND ARRAY[o.start_node, o.end_node] && ARRAY[e.start_node, e.end_node]
            ) AS is_roundabout_edge
        FROM road_graph.edges AS e
        JOIN road_graph.roads AS r ON r.road_code = e.road_code
        WHERE ST_Length(e.geom) < min_length
        AND (_road_codes IS NULL OR e.road_code = ANY(_road_codes))
    ),
    -- The edges of the roundabouts, or arriving at a roundabout, are often short: they are ignored,
    -- unless they are reduced to a point.
    -- The node to keep is the node with the most edges, or else the node with the lowest id
    issues AS (
        SELECT
            s.*,
            s.edge_length < zero_length AS is_zero_length,
            CASE
                WHEN s.start_edge_count > s.end_edge_count THEN True
                WHEN s.start_edge_count < s.end_edge_count THEN False
                ELSE s.start_node <= s.end_node
            END AS keep_start
        FROM short_edges AS s
        WHERE NOT s.is_roundabout_edge OR s.edge_length < zero_length
    )
    SELECT
        'G09'::text,
        'Short edge'::text,
        CASE WHEN i.is_zero_length THEN 'error' ELSE 'warning' END,
        i.road_code,
        ARRAY[i.id],
        CASE WHEN i.keep_start THEN ARRAY[i.start_node, i.end_node] ELSE ARRAY[i.end_node, i.start_node] END,
        NULL::integer[],
        jsonb_build_object(
            'length', round(i.edge_length::numeric, 2),
            'start_edge_count', i.start_edge_count,
            'end_edge_count', i.end_edge_count,
            'is_roundabout_edge', i.is_roundabout_edge
        ),
        -- The only edge of a road is not removed: the road would not have any edge anymore
        CASE WHEN i.road_edge_count > 1 THEN 'collapse_edge' ELSE NULL END,
        CASE
            WHEN i.road_edge_count = 1 THEN NULL
            ELSE jsonb_build_object(
                'edge_id', i.id,
                'keep_node_id', CASE WHEN i.keep_start THEN i.start_node ELSE i.end_node END,
                'remove_node_id', CASE WHEN i.keep_start THEN i.end_node ELSE i.start_node END
            )
        END,
        ST_LineInterpolatePoint(i.geom, 0.5),
        i.geom
    FROM issues AS i
    ORDER BY i.road_code, i.id
    ;
END;
$$;


-- FUNCTION check_graph_short_edges(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_short_edges(_road_codes text[], _options jsonb) IS 'Check G09 run by the function check_graph: find the short edges, often coming from the digitizing,
for example two junctions a few decimeters from each other.

An issue is returned for each edge shorter than the option min_length (3 m by default).
The edges of the roundabouts and the edges arriving at a roundabout or leaving it are often short: they are ignored,
unless they are reduced to a point (less than 10 cm). The severity is error for an edge reduced to a point, else warning.
The details give the length, the number of other edges at the start and end nodes, and if the edge is near a roundabout.

The issue can be fixed with the action collapse_edge, which deletes the edge and merges its nodes,
adding its geometry to the next or previous edge of the same road: the node to keep is the node with the most edges, or else the node with the lowest id,
and is the first node of node_ids. The only edge of a road has no fix action.';


-- check_graph_t_junction_gaps(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_t_junction_gaps(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between the free end of an edge and another edge
    tolerance real = Coalesce((_options->>'tolerance')::real, 2.0);
    -- Distance used by the triggers to split an edge by a node, and to reuse an existing node
    node_tolerance real = 0.50;
    -- Maximum distance between two connected edges
    connected_tolerance real = 0.001;
BEGIN
    RETURN QUERY
    WITH
    -- Start and end points of the edges
    ends AS (
        SELECT e.id, e.road_code, e.geom AS edge_geom, 'start'::text AS side, e.start_node AS node_id,
            ST_StartPoint(e.geom) AS point, ST_EndPoint(e.geom) AS opposite_point
        FROM road_graph.edges AS e
        WHERE _road_codes IS NULL OR e.road_code = ANY(_road_codes)
        UNION ALL
        SELECT e.id, e.road_code, e.geom AS edge_geom, 'end'::text AS side, e.end_node AS node_id,
            ST_EndPoint(e.geom) AS point, ST_StartPoint(e.geom) AS opposite_point
        FROM road_graph.edges AS e
        WHERE _road_codes IS NULL OR e.road_code = ANY(_road_codes)
    ),
    -- Free ends: no other edge is connected to them
    free_ends AS (
        SELECT f.*
        FROM ends AS f
        WHERE NOT EXISTS (
            SELECT 1
            FROM road_graph.edges AS o
            WHERE o.id != f.id
            AND ST_DWithin(o.geom, f.point, connected_tolerance)
        )
    ),
    -- Closest other edge less than the tolerance from each free end. Are ignored:
    -- * the edges connected to the opposite end of the edge, for example its next edge if it is very short,
    -- * the edges crossed by the edge near its free end: the edge goes beyond the other edge,
    --   the crossing is found by the check G01
    gaps AS (
        SELECT DISTINCT ON (f.id, f.side)
            f.*,
            o.id AS other_id, o.road_code AS other_road_code,
            ST_Distance(o.geom, f.point) AS distance,
            ST_ClosestPoint(o.geom, f.point) AS closest_point,
            ST_StartPoint(o.geom) AS other_start, ST_EndPoint(o.geom) AS other_end
        FROM free_ends AS f
        JOIN road_graph.edges AS o
            ON o.id != f.id
            AND ST_DWithin(o.geom, f.point, tolerance)
            AND NOT ST_DWithin(o.geom, f.opposite_point, connected_tolerance)
            AND NOT (
                ST_Intersects(o.geom, f.edge_geom)
                AND ST_DWithin(ST_Intersection(o.geom, f.edge_geom), f.point, tolerance)
            )
        ORDER BY f.id, f.side, ST_Distance(o.geom, f.point)
    ),
    -- Point to join: the closest point of the other edge,
    -- or its start or end point if it is closer than the distance used by the triggers to split it
    targets AS (
        SELECT
            g.*,
            CASE
                WHEN ST_DWithin(g.closest_point, g.other_start, node_tolerance)
                    AND ST_Distance(g.closest_point, g.other_start) <= ST_Distance(g.closest_point, g.other_end)
                    THEN g.other_start
                WHEN ST_DWithin(g.closest_point, g.other_end, node_tolerance)
                    THEN g.other_end
                ELSE g.closest_point
            END AS target
        FROM gaps AS g
    ),
    -- Two free ends close to each other: keep only one issue
    issues AS (
        SELECT t.*
        FROM targets AS t
        WHERE NOT EXISTS (
            SELECT 1
            FROM free_ends AS f
            WHERE f.id = t.other_id
            AND ST_Equals(f.point, t.target)
            AND f.id < t.id
            AND ST_DWithin(f.point, t.point, tolerance)
        )
    )
    SELECT
        'G02'::text,
        'Edge ending near another edge without being connected'::text,
        'error'::text,
        i.road_code,
        ARRAY[i.id, i.other_id],
        CASE WHEN i.node_id IS NULL THEN NULL ELSE ARRAY[i.node_id] END,
        NULL::integer[],
        jsonb_build_object(
            'road_codes', jsonb_build_array(i.road_code, i.other_road_code),
            'distance', round(ST_Distance(i.point, i.target)::numeric, 2),
            -- The free end joins the other edge in its middle, or at its start or end point
            'join_type', CASE WHEN ST_Equals(i.target, i.closest_point) THEN 'edge' ELSE 'edge_end' END
        ),
        'extend_edge'::text,
        jsonb_build_object(
            'edge_id', i.id,
            'side', i.side,
            'point', ST_AsEWKT(i.point),
            'target', ST_AsEWKT(i.target)
        ),
        i.point,
        ST_MakeLine(i.point, i.target)
    FROM issues AS i
    ORDER BY i.road_code, i.id, i.side
    ;
END;
$$;


-- FUNCTION check_graph_t_junction_gaps(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_t_junction_gaps(_road_codes text[], _options jsonb) IS 'Check G02 run by the function check_graph: find the edges ending near another edge without being connected to it,
for example a road arriving on another road and stopping a few decimeters before it (T junction).

An issue is returned for each free end of an edge (no other edge is connected to it)
which is less than the tolerance from another edge: option tolerance, 2 m by default.
The edges connected to the opposite end of the edge are ignored, for example its next edge if it is very short,
and the edges crossed by the edge near its free end: the edge goes beyond the other edge, which is found by the check G01.
When two free ends are close to each other, only one issue is returned.

The point to join is the closest point of the other edge, or its start or end point if it is less than 50 cm from it.
The details give the road codes of the two edges, the distance, and the join type: edge or edge_end.
The issue can be fixed with the action extend_edge, which adds the point to join at the free end of the edge.';


-- check_graph_useless_nodes(text[], jsonb)
CREATE FUNCTION road_graph.check_graph_useless_nodes(_road_codes text[], _options jsonb) RETURNS TABLE(check_code text, check_title text, severity text, road_code text, edge_ids integer[], node_ids integer[], marker_ids integer[], details jsonb, fix_action text, fix_params jsonb, geom geometry, geom_detail geometry)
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


-- FUNCTION check_graph_useless_nodes(_road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.check_graph_useless_nodes(_road_codes text[], _options jsonb) IS 'Check G04 run by the function check_graph: find the useless nodes, which can be deleted.

An issue is returned for each node without edge (only when all the roads are checked),
and for each node between two edges of the same road which can be merged: one edge arrives at the node
and the other one leaves it, with the same value of no_intersection_cutting, they do not form a loop,
and they only touch each other at the node.
The node where a closed ring starts is not useless: the arriving edge has no next edge,
and the leaving edge has no previous edge (except for the roundabouts, whose edges have no links).
The details give the node type (no_edge or two_edges) and the road code of the edges.

The issue can be fixed with the action delete_node, which deletes the node: the triggers merge the two edges.';


-- clean_digitized_roundabout(text)
CREATE FUNCTION road_graph.clean_digitized_roundabout(_road_code text) RETURNS boolean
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


-- copy_data_to_editing_session(integer)
CREATE FUNCTION road_graph.copy_data_to_editing_session(_editing_session_id integer) RETURNS boolean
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


-- FUNCTION copy_data_to_editing_session(_editing_session_id integer)
COMMENT ON FUNCTION road_graph.copy_data_to_editing_session(_editing_session_id integer) IS 'Copy production data from the road_graph shema to the road_graph_editing schema corresponding to the given editing session ID.

The roads crossing the polygon of the editing session are copied, with all their edges, nodes and markers.
The nodes without edge located inside the polygon are also copied.';


-- create_all_roundabouts_virtual_markers(text[])
CREATE FUNCTION road_graph.create_all_roundabouts_virtual_markers(_roundabout_codes text[] DEFAULT NULL::text[]) RETURNS TABLE(roundabout_code text, road_code text, entry_marker integer, entry_abscissa real, exit_marker integer, exit_abscissa real, length real, marker_id integer, marker_code integer, marker_abscissa real, status text)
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


-- create_queries_from_editing_session(integer)
CREATE FUNCTION road_graph.create_queries_from_editing_session(_editing_session_id integer) RETURNS TABLE(sql_text text)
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


-- FUNCTION create_queries_from_editing_session(_editing_session_id integer)
COMMENT ON FUNCTION road_graph.create_queries_from_editing_session(_editing_session_id integer) IS 'Build SQL queries to run from the editing_sessions.logged_ids column content for the given editing session.

For each table, the objects are deleted, then updated, then inserted.
The nodes used by edges which have not been copied into the editing session are not deleted.';


-- create_roundabout_virtual_markers(text, text)
CREATE FUNCTION road_graph.create_roundabout_virtual_markers(_roundabout_code text, _road_code text DEFAULT NULL::text) RETURNS TABLE(roundabout_code text, road_code text, entry_marker integer, entry_abscissa real, exit_marker integer, exit_abscissa real, length real, marker_id integer, marker_code integer, marker_abscissa real, status text)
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


-- drop_editing_session(integer)
CREATE FUNCTION road_graph.drop_editing_session(_editing_session_id integer) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'public', 'pg_temp'
    AS $$
DECLARE
    editing_session_record record;
    _set_config text;
    _set_val bigint;
BEGIN
    -- Get editing session record
    -- The quoted schema name "road_graph" is not replaced by the plugin
    -- since we need to get information from the road_graph schema,
    -- not the copy
    SELECT INTO editing_session_record
        *
    FROM "road_graph".editing_sessions
    WHERE id = _editing_session_id
    ;

    -- Raise exception if no record found
    IF editing_session_record.id IS NULL THEN
        RAISE EXCEPTION 'There is no editing session in the database with given id % !', _editing_session_id;
    END IF;

    -- Truncate road_graph_editing tables
    TRUNCATE road_graph_editing.roads CASCADE;
    TRUNCATE road_graph_editing.markers CASCADE;
    TRUNCATE road_graph_editing.edges CASCADE;
    TRUNCATE road_graph_editing.nodes CASCADE;
    TRUNCATE road_graph_editing.editing_sessions CASCADE;
    TRUNCATE road_graph_editing.graph_issues RESTART IDENTITY;

    -- Set the sequences back to the maximum id in the main tables
    SELECT INTO _set_val
        setval(pg_get_serial_sequence('"road_graph".roads', 'id'), (SELECT max(id) FROM "road_graph".roads))
    ;
    SELECT INTO _set_val
        setval(pg_get_serial_sequence('"road_graph".markers', 'id'), (SELECT max(id) FROM "road_graph".markers))
    ;
    SELECT INTO _set_val
        setval(pg_get_serial_sequence('"road_graph".edges', 'id'), (SELECT max(id) FROM "road_graph".edges))
    ;
    SELECT INTO _set_val
        setval(pg_get_serial_sequence('"road_graph".nodes', 'id'), (SELECT max(id) FROM "road_graph".nodes))
    ;

    -- Delete merged editing session
    DELETE FROM "road_graph".editing_sessions
    WHERE id = _editing_session_id
    ;

    RETURN True;
END;
$$;


-- FUNCTION drop_editing_session(_editing_session_id integer)
COMMENT ON FUNCTION road_graph.drop_editing_session(_editing_session_id integer) IS 'Delete the given editing session and truncate all the table of the road_graph_editing schema';


-- editing_survey()
CREATE FUNCTION road_graph.editing_survey() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    object_geom geometry;
    object_id integer;
    editing_session_geom geometry;
    original_edge_object record;
    new_logged_ids jsonb;
BEGIN

    -- Do nothing if the table is inside the production road_graph schema
    IF TG_TABLE_SCHEMA = 'road_graph' THEN
        IF TG_OP = 'DELETE' THEN
            RETURN OLD;
        ELSE
            RETURN NEW;
        END IF;
    END IF;

    -- Do nothing if the object has not changed for an update
    IF TG_OP = 'UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN
        RETURN NEW;
    END IF;

    -- Do nothing if data are the same as the road_graph data
    -- Since UPDATEs can occur on newly created object in the road_graph_editing schema
    -- we must check if a corresponding object exists in the road_graph schema
    -- before checking if they are equal
    IF TG_OP = 'UPDATE' AND TG_TABLE_NAME = 'edges' THEN
        -- We use the quoted schema name "road_graph" to avoid using syntax
        -- such as road_graph.xxxxx as it can be replaced by QGIS plugin
        -- when creating the road_graph_editing schema

        -- Get original edge
        SELECT INTO original_edge_object
            *
        FROM "road_graph".edges
        WHERE id = NEW.id
        ;
        IF
            original_edge_object IS NOT NULL
            AND md5(to_json(NEW.*)::text) = md5(to_json(original_edge_object.*)::text)
        THEN
            RETURN NEW;
        END IF;
    END IF;

    -- 1/ Check if geometry is inside the editing session geometry
    -- Get editing session geometry
    IF to_jsonb(NEW) ? 'geom' THEN
        SELECT INTO editing_session_geom
            geom
        FROM road_graph_editing.editing_sessions
        LIMIT 1
        ;

        -- Get edited object geometry
        IF TG_OP = 'DELETE' THEN
            object_geom = OLD.geom;
        ELSE
            object_geom = NEW.geom;
        END IF;

        -- Check if the inserted, updated or deleted geometry is inside the editing session polygon
        -- The actual check depends on the operation
        IF TG_OP IN ('INSERT', 'DELETE') THEN
            -- INSERT AND DELETE must concern geometries which are fully inside the polygon
            -- NB : We must be less rigid since split actions can insert or update
            -- an edge which is not fully in the polygon
            -- IF NOT ST_Within(object_geom, editing_session_geom) THEN
            IF NOT ST_Intersects(object_geom, editing_session_geom) THEN
                RAISE EXCEPTION
                    -- 'The object geometry must be strictly inside the editing session polygon
                    -- object = %, polygon = %',
                    'The object geometry must intersect the editing session polygon
                    object = %, polygon = %',
                    ST_AsText(object_geom),
                    ST_AsText(editing_session_geom)
                ;
            END IF;
        END IF;

        -- UPDATE must modify only the part of the geometry which is inside the polygon
        IF TG_OP = 'UPDATE' AND NOT ST_Equals(OLD.geom, NEW.geom) THEN
            IF (
                -- Easy for points
                TG_TABLE_NAME != 'edges'
                AND NOT ST_Within(object_geom, editing_session_geom)
            )
            OR (
                -- For edges (linestrings) we must check the user did not change
                -- the geometry outside the polygon
                -- TODO : issue when deleting node which launches the merge of 2 edges
                -- the edge which was outside the polygon has been merged which modifies its geometry
                -- We do not enforce this constraint
                TG_TABLE_NAME = 'edges'
                /*
                AND NOT ST_Equals(
                    ST_SymDifference(OLD.geom, editing_session_geom),
                    ST_SymDifference(NEW.geom, editing_session_geom)
                )
                */
                AND NOT ST_Intersects(object_geom, editing_session_geom)
            )
            THEN
                -- RAISE EXCEPTION 'The updated geometry must be strictly inside the editing session polygon';
                RAISE EXCEPTION 'The updated geometry must intersect the editing session polygon';
            END IF;
        END IF;
    END IF;

    -- 2/ Log editing inside the road_graph_editing table*
    -- edited object id
    object_id := CASE
        WHEN TG_OP = 'DELETE' THEN OLD.id
        ELSE NEW.id
    END
    ;

    -- Update log in the editing session
    -- We use the quoted schema name "road_graph" to avoid using syntax
    -- such as road_graph.xxxxx as it can be replaced by QGIS plugin
    -- when creating the road_graph_editing schema
    SELECT INTO new_logged_ids
        logged_ids
    FROM "road_graph".editing_sessions
    WHERE unique_code = (
        SELECT unique_code
        FROM road_graph_editing.editing_sessions
        LIMIT 1
    )
    ;

    IF new_logged_ids[TG_TABLE_NAME] IS NULL THEN
        new_logged_ids[TG_TABLE_NAME] = '{}'::jsonb;
        new_logged_ids[TG_TABLE_NAME][object_id::text] = format('"%s"', substr(TG_OP, 1, 1))::jsonb;
    ELSE
        IF new_logged_ids[TG_TABLE_NAME][object_id::text] IS NULL THEN
            new_logged_ids[TG_TABLE_NAME][object_id::text] = format('"%s"', substr(TG_OP, 1, 1))::jsonb;
        ELSE
            -- DELETE
            IF TG_OP = 'DELETE' THEN
                -- If the DELETE comes after an INSERT, remove it completely
                -- The user has just deleted an object which has been inserted in the editing session
                IF new_logged_ids[TG_TABLE_NAME][object_id::text] = '"I"'::jsonb THEN
                    new_logged_ids = new_logged_ids #- (format('{%s,%s}', TG_TABLE_NAME, object_id::text))::text[];
                ELSE
                    new_logged_ids[TG_TABLE_NAME][object_id::text] = '"D"';
                END IF;
            -- UPDATE
            ELSIF TG_OP = 'UPDATE' THEN
                -- If the UPDATE comes after an INSERT, keep the I
                -- The object could be updated several times afterwards
                -- we must keep the track of its insert
                IF new_logged_ids[TG_TABLE_NAME][object_id::text] = '"I"'::jsonb THEN
                     new_logged_ids = new_logged_ids;
                ELSE
                    new_logged_ids[TG_TABLE_NAME][object_id::text] = '"U"';
                END IF;
            -- INSERT
            ELSE
                new_logged_ids[TG_TABLE_NAME][object_id::text] = '"I"';
            END IF;
        END IF;
    END IF;

    UPDATE "road_graph".editing_sessions
    SET
        -- Add the id of the object
        logged_ids = new_logged_ids,
        "status" = 'edited'
    WHERE unique_code = (
        SELECT unique_code
        FROM road_graph_editing.editing_sessions
        LIMIT 1
    )
    ;

    -- Return object
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    ELSE
        RETURN NEW;
    END IF;

END;
$$;


-- FUNCTION editing_survey()
COMMENT ON FUNCTION road_graph.editing_survey() IS 'Logs the modifications done inside the editing session schema tables.
It also check that the edited geometries are inside the editing session polygon.';


-- fix_graph_collapse_edge(jsonb)
CREATE FUNCTION road_graph.fix_graph_collapse_edge(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    edge record;
    keep_node record;
    remove_node_id integer;
    extended_edge_id integer;
BEGIN
    -- The edge may have been removed or modified by a previous fix
    SELECT e.*
    INTO edge
    FROM road_graph.edges AS e
    WHERE e.id = (_params->>'edge_id')::integer
    ;
    IF edge.id IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The edge %s does not exist anymore', _params->>'edge_id')
        );
    END IF;
    IF NOT ARRAY[edge.start_node, edge.end_node] @> ARRAY[
        (_params->>'keep_node_id')::integer, (_params->>'remove_node_id')::integer
    ] THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The nodes of the edge %s have changed', edge.id)
        );
    END IF;
    IF (SELECT count(*) FROM road_graph.edges AS e WHERE e.road_code = edge.road_code) = 1 THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', format('The edge %s is the only edge of the road %s', edge.id, edge.road_code)
        );
    END IF;
    -- An edge starting and ending at the same node, for example an edge reduced to a point
    -- after being cut, is only deleted
    IF edge.start_node = edge.end_node THEN
        DELETE FROM road_graph.edges AS e
        WHERE e.id = edge.id
        ;
        RETURN jsonb_build_object(
            'status', 'success',
            'message', format(
                'The edge %s starting and ending at the node %s has been deleted', edge.id, edge.start_node
            )
        );
    END IF;

    SELECT n.*
    INTO keep_node
    FROM road_graph.nodes AS n
    WHERE n.id = (_params->>'keep_node_id')::integer
    ;
    remove_node_id = (_params->>'remove_node_id')::integer;

    -- The edges extended or moved below run along the short edge and pass near the node to remove:
    -- the variables prevent the triggers from splitting them at the crossings with the short edge
    -- and at the node to remove (see after_edge_insert_or_update)
    PERFORM set_config('road.graph.edge.crossing.node.creation.pending', 'yes', true);
    PERFORM set_config('road.graph.merge.edges.useless.node', remove_node_id::text, true);

    -- The edge of the same road following the short edge at the node to remove, if there is only one,
    -- is extended with the geometry of the short edge up to the node to keep: the geometry of the road is kept
    SELECT e.id
    INTO extended_edge_id
    FROM road_graph.edges AS e
    WHERE e.road_code = edge.road_code
    AND e.id != edge.id
    AND (
        (remove_node_id = edge.end_node AND e.start_node = remove_node_id)
        OR (remove_node_id = edge.start_node AND e.end_node = remove_node_id)
    )
    AND (
        SELECT count(*)
        FROM road_graph.edges AS x
        WHERE x.road_code = edge.road_code
        AND x.id != edge.id
        AND remove_node_id IN (x.start_node, x.end_node)
    ) = 1
    ;
    IF extended_edge_id IS NOT NULL THEN
        UPDATE road_graph.edges AS e
        SET geom = ST_RemoveRepeatedPoints(
            CASE
                WHEN remove_node_id = edge.end_node THEN ST_MakeLine(edge.geom, e.geom)
                ELSE ST_MakeLine(e.geom, edge.geom)
            END
        )
        WHERE e.id = extended_edge_id
        ;
    END IF;

    -- Move the start and end points of the other edges of the node to remove to the node to keep,
    -- for example the edges of the other roads: the triggers use the closest node, i.e. the node to keep
    UPDATE road_graph.edges AS e
    SET geom = ST_SetPoint(e.geom, 0, keep_node.geom)
    WHERE e.start_node = remove_node_id
    AND e.id != edge.id
    ;
    UPDATE road_graph.edges AS e
    SET geom = ST_SetPoint(e.geom, ST_NPoints(e.geom) - 1, keep_node.geom)
    WHERE e.end_node = remove_node_id
    AND e.id != edge.id
    ;
    PERFORM set_config('road.graph.edge.crossing.node.creation.pending', 'no', true);
    PERFORM set_config('road.graph.merge.edges.useless.node', '-1', true);

    -- Delete the short edge, then the node to remove if it is not used anymore
    DELETE FROM road_graph.edges AS e
    WHERE e.id = edge.id
    ;
    DELETE FROM road_graph.nodes AS n
    WHERE n.id = remove_node_id
    AND NOT EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        WHERE remove_node_id IN (e.start_node, e.end_node)
    )
    ;

    -- Check no edge uses the node to remove anymore.
    -- If not, the exception cancels the changes of this fix (see fix_graph_issue)
    IF EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        WHERE remove_node_id IN (e.start_node, e.end_node)
    ) THEN
        RAISE EXCEPTION 'The edges of the node % could not be moved to the node %', remove_node_id, keep_node.id;
    END IF;

    RETURN jsonb_build_object(
        'status', 'success',
        'message', format(
            'The edge %s has been deleted%s, and the edges of the node %s have been moved to the node %s',
            edge.id,
            CASE
                WHEN extended_edge_id IS NULL THEN ''
                ELSE format(' and its geometry added to the edge %s', extended_edge_id)
            END,
            remove_node_id, keep_node.id
        )
    );
END;
$$;


-- FUNCTION fix_graph_collapse_edge(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_collapse_edge(_params jsonb) IS 'Action collapse_edge run by the function fix_graph_issue, to fix the issues of the check G09:
remove a short edge, by merging its two nodes.

The parameter _params must contain the ids of the edge, of the node to keep and of the node to remove:
{"edge_id": 12, "keep_node_id": 34, "remove_node_id": 56}.
The edge of the same road following the short edge at the node to remove is extended with the geometry
of the short edge up to the node to keep: the geometry of the road is kept. The start and end points
of the other edges of the node to remove, for example the edges of the other roads, are moved to the node to keep.
Then the edge and the node to remove are deleted. The only edge of a road is not removed.
An edge starting and ending at the same node, for example an edge reduced to a point after being cut, is only deleted.

It returns a JSON object with the keys status (success, skipped if the edge does not exist anymore
or its nodes have changed, or error) and message.';


-- fix_graph_cut_edges(jsonb)
CREATE FUNCTION road_graph.fix_graph_cut_edges(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Distance used by the triggers to split an edge by a node, and to reuse an existing node
    tolerance real = 0.50;
    cut_point geometry;
    node_id integer;
BEGIN
    cut_point = ST_GeomFromEWKT(_params->>'point');
    IF cut_point IS NULL THEN
        RETURN jsonb_build_object('status', 'error', 'message', 'The parameter point is missing');
    END IF;

    -- The issue has already been fixed if no edge must be split at this point:
    -- no edge which can be cut passes there without starting or ending there
    IF NOT EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        WHERE ST_DWithin(e.geom, cut_point, tolerance)
        AND NOT ST_DWithin(ST_StartPoint(e.geom), cut_point, tolerance)
        AND NOT ST_DWithin(ST_EndPoint(e.geom), cut_point, tolerance)
        AND NOT Coalesce(e.no_intersection_cutting, False)
    ) THEN
        RETURN jsonb_build_object('status', 'skipped', 'message', 'No edge to split at this point');
    END IF;

    -- Use the existing node close to the cut_point, if any: touching it splits the edges under it
    SELECT n.id
    INTO node_id
    FROM road_graph.nodes AS n
    WHERE ST_DWithin(n.geom, cut_point, tolerance)
    ORDER BY n.geom <-> cut_point
    LIMIT 1
    ;
    IF node_id IS NOT NULL THEN
        SET LOCAL road.graph.edge.update.touching.node = 'yes';
        UPDATE road_graph.nodes AS n
        SET geom = n.geom
        WHERE n.id = node_id
        ;
        SET LOCAL road.graph.edge.update.touching.node = 'no';
        RETURN jsonb_build_object(
            'status', 'success',
            'message', format('The edges have been split by the existing node %s', node_id)
        );
    END IF;

    -- Create a node at the point: the triggers split the edges under it
    INSERT INTO road_graph.nodes (geom)
    VALUES (cut_point)
    RETURNING id INTO node_id
    ;

    RETURN jsonb_build_object(
        'status', 'success',
        'message', format('The edges have been split by the new node %s', node_id)
    );
END;
$$;


-- FUNCTION fix_graph_cut_edges(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_cut_edges(_params jsonb) IS 'Action cut_edges run by the function fix_graph_issue, to fix the issues of the check G01:
split the edges crossing each other at the given point.

The parameter _params must contain the crossing point as EWKT: {"point": "SRID=2154;POINT(x y)"}.
A node is created at this point, or the existing node less than 50 cm from it is used,
and the triggers split the edges passing there.

It returns a JSON object with the keys status (success, or skipped if no edge must be split at this point) and message.';


-- fix_graph_delete_duplicate_edges(jsonb)
CREATE FUNCTION road_graph.fix_graph_delete_duplicate_edges(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    kept_edge record;
    duplicate_id integer;
    deleted_ids integer[];
    tolerance real = Coalesce((_params->>'tolerance')::real, 0.5);
BEGIN
    -- The kept edge may have been removed or modified by a previous fix
    SELECT e.*
    INTO kept_edge
    FROM road_graph.edges AS e
    WHERE e.id = (_params->>'edge_id')::integer
    ;
    IF kept_edge.id IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The edge %s does not exist anymore', _params->>'edge_id')
        );
    END IF;

    -- Delete the duplicates which are still duplicates of the kept edge, one by one:
    -- the trigger after_edge_delete links the previous and next edges of each deleted edge
    FOR duplicate_id IN
        SELECT d.id
        FROM road_graph.edges AS d
        WHERE d.id IN (SELECT jsonb_array_elements_text(_params->'duplicate_edge_ids')::integer)
        AND d.road_code = kept_edge.road_code
        AND (
            (d.start_node = kept_edge.start_node AND d.end_node = kept_edge.end_node)
            OR (d.start_node = kept_edge.end_node AND d.end_node = kept_edge.start_node)
        )
        AND ST_HausdorffDistance(d.geom, kept_edge.geom) <= tolerance
        ORDER BY d.id DESC
    LOOP
        DELETE FROM road_graph.edges AS e
        WHERE e.id = duplicate_id
        ;
        deleted_ids = deleted_ids || duplicate_id;
    END LOOP;

    IF deleted_ids IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The edge %s has no duplicate anymore', kept_edge.id)
        );
    END IF;
    RETURN jsonb_build_object(
        'status', 'success',
        'message', format(
            'The edges %s duplicating the edge %s have been deleted',
            array_to_string(ARRAY(SELECT unnest(deleted_ids) ORDER BY 1), ', '), kept_edge.id
        )
    );
END;
$$;


-- FUNCTION fix_graph_delete_duplicate_edges(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_delete_duplicate_edges(_params jsonb) IS 'Action delete_duplicate_edges run by the function fix_graph_issue, to fix the issues of the check G12:
delete the duplicates of an edge.

The parameters give the kept edge, the duplicate edges and the tolerance:
{"edge_id": 12, "duplicate_edge_ids": [13, 14], "tolerance": 0.5}.
Only the edges which are still duplicates of the kept edge, with the same road code, are deleted, one by one:
the trigger after_edge_delete links the previous and next edges of each deleted edge.

It returns a JSON object with the keys status (success, skipped if there is no duplicate anymore, or error) and message.';


-- fix_graph_delete_node(jsonb)
CREATE FUNCTION road_graph.fix_graph_delete_node(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    node record;
    edges_data record;
    kept_edge record;
BEGIN
    -- The node may have been deleted by a previous fix
    SELECT n.*
    INTO node
    FROM road_graph.nodes AS n
    WHERE n.id = (_params->>'node_id')::integer
    ;
    IF node.id IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The node %s does not exist anymore', _params->>'node_id')
        );
    END IF;

    -- Edges of the node: the edge arriving at the node and the edge leaving it.
    -- An edge starting and ending at the node (loop) is neither arriving nor leaving
    SELECT
        count(e.id) AS edge_count,
        count(DISTINCT e.road_code) AS road_code_count,
        count(DISTINCT Coalesce(e.no_intersection_cutting, False)) AS cutting_count,
        (array_agg(e.id) FILTER (WHERE x.is_arriving))[1] AS arriving_edge_id,
        (array_agg(e.start_node) FILTER (WHERE x.is_arriving))[1] AS start_node_id,
        (array_agg(e.geom) FILTER (WHERE x.is_arriving))[1] AS arriving_geom,
        (array_agg(e.id) FILTER (WHERE x.is_leaving))[1] AS leaving_edge_id,
        (array_agg(e.end_node) FILTER (WHERE x.is_leaving))[1] AS end_node_id,
        (array_agg(e.geom) FILTER (WHERE x.is_leaving))[1] AS leaving_geom
    INTO edges_data
    FROM road_graph.edges AS e,
    LATERAL (
        SELECT
            e.end_node = node.id AND e.start_node != node.id AS is_arriving,
            e.start_node = node.id AND e.end_node != node.id AS is_leaving
    ) AS x
    WHERE node.id IN (e.start_node, e.end_node)
    ;

    -- Node without edge: delete it
    IF edges_data.edge_count = 0 THEN
        DELETE FROM road_graph.nodes AS n
        WHERE n.id = node.id
        ;
        RETURN jsonb_build_object(
            'status', 'success',
            'message', format('The node %s without edge has been deleted', node.id)
        );
    END IF;

    -- The node may have been connected to other edges by a previous fix
    IF NOT (
        edges_data.edge_count = 2
        AND edges_data.road_code_count = 1
        AND edges_data.cutting_count = 1
        AND edges_data.arriving_edge_id IS NOT NULL
        AND edges_data.leaving_edge_id IS NOT NULL
        AND edges_data.start_node_id != edges_data.end_node_id
    ) THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The node %s is not useless anymore', node.id)
        );
    END IF;

    -- The two edges must only touch each other at the node:
    -- an edge crossing the other one cannot be merged
    IF NOT ST_Touches(edges_data.arriving_geom, edges_data.leaving_geom) THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', format(
                'The edges %s and %s cross each other and cannot be merged: '
                || 'fix the issues of the check G01 first',
                edges_data.arriving_edge_id, edges_data.leaving_edge_id
            )
        );
    END IF;

    -- Delete the node: the trigger before_node_delete merges the two edges into the edge with the lowest id
    -- An error of the triggers, for example a node still used by an edge, cancels the changes of this fix
    BEGIN
        DELETE FROM road_graph.nodes AS n
        WHERE n.id = node.id
        ;
    EXCEPTION WHEN foreign_key_violation THEN
        RAISE EXCEPTION
            'The edges % and % cannot be merged: fix the issues of the checks G01 and G03 first',
            edges_data.arriving_edge_id, edges_data.leaving_edge_id
        ;
    END;

    -- Check the merged edge goes from the start node of the arriving edge to the end node of the leaving edge.
    -- If not, for example if the merged edge has been split by the triggers at a crossing or near another node,
    -- the exception cancels the changes of this fix (see fix_graph_issue)
    SELECT e.id, e.start_node, e.end_node, count(*) OVER () AS edge_count
    INTO kept_edge
    FROM road_graph.edges AS e
    WHERE e.id IN (edges_data.arriving_edge_id, edges_data.leaving_edge_id)
    LIMIT 1
    ;
    IF kept_edge.id IS NULL
        OR kept_edge.edge_count != 1
        OR kept_edge.start_node IS DISTINCT FROM edges_data.start_node_id
        OR kept_edge.end_node IS DISTINCT FROM edges_data.end_node_id
    THEN
        -- The message is split in string constants on separate lines, which are concatenated
        RAISE EXCEPTION
            'The edges % and % cannot be merged without other changes of the graph, '
            'for example because they cross other edges or pass near other nodes: '
            'fix the issues of the checks G01 and G03 first',
            edges_data.arriving_edge_id, edges_data.leaving_edge_id
        ;
    END IF;

    RETURN jsonb_build_object(
        'status', 'success',
        'message', format(
            'The node %s has been deleted, and the edges %s and %s have been merged into the edge %s',
            node.id, edges_data.arriving_edge_id, edges_data.leaving_edge_id, kept_edge.id
        )
    );
END;
$$;


-- FUNCTION fix_graph_delete_node(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_delete_node(_params jsonb) IS 'Action delete_node run by the function fix_graph_issue, to fix the issues of the check G04:
delete a useless node.

The parameter _params must contain the id of the node: {"node_id": 12}.
A node without edge is deleted. A node between two edges of the same road is deleted
if one edge arrives at the node and the other one leaves it: the trigger before_node_delete merges the two edges
into the edge with the lowest id. If the merged edge is not between the start node of the first edge
and the end node of the second edge, for example because it has been split at a crossing with another edge,
an exception is raised: the function fix_graph_issue cancels the changes and returns an error.

It returns a JSON object with the keys status (success, skipped if the node does not exist anymore
or is not useless anymore, or error) and message.';


-- fix_graph_extend_edge(jsonb)
CREATE FUNCTION road_graph.fix_graph_extend_edge(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between two connected edges
    connected_tolerance real = 0.001;
    -- Distance used by the triggers to reuse an existing node for the start or end point of an edge
    node_tolerance real = 0.50;
    -- Precision of the geometries: the coordinates of the nodes and edges are rounded to 10 cm
    precision_tolerance real = 0.10;
    free_end geometry;
    target geometry;
    edge record;
    free_node_id integer;
    target_node record;
BEGIN
    free_end = ST_GeomFromEWKT(_params->>'point');
    target = ST_GeomFromEWKT(_params->>'target');
    IF free_end IS NULL OR target IS NULL OR _params->>'side' NOT IN ('start', 'end') THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', 'The parameters edge_id, side, point and target are needed'
        );
    END IF;

    -- The edge must still end at the free end
    SELECT e.*
    INTO edge
    FROM road_graph.edges AS e
    WHERE e.id = (_params->>'edge_id')::integer
    AND ST_DWithin(
        CASE WHEN _params->>'side' = 'start' THEN ST_StartPoint(e.geom) ELSE ST_EndPoint(e.geom) END,
        free_end,
        connected_tolerance
    )
    ;
    IF edge.id IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The edge %s does not end anymore at the given point', _params->>'edge_id')
        );
    END IF;

    -- The free end may have been connected by a previous fix
    IF EXISTS (
        SELECT 1
        FROM road_graph.edges AS o
        WHERE o.id != edge.id
        AND ST_DWithin(o.geom, free_end, connected_tolerance)
    ) THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The edge %s is already connected at this point', edge.id)
        );
    END IF;
    free_node_id = CASE WHEN _params->>'side' = 'start' THEN edge.start_node ELSE edge.end_node END;

    -- Existing node at the point to join, for example the start or end point of the other edge
    SELECT n.id, n.geom
    INTO target_node
    FROM road_graph.nodes AS n
    WHERE ST_DWithin(n.geom, target, precision_tolerance)
    AND n.id IS DISTINCT FROM free_node_id
    ORDER BY n.geom <-> target, n.id
    LIMIT 1
    ;

    IF target_node.id IS NOT NULL THEN
        -- Connect the free end to this node. If the free end is less than 50 cm from it,
        -- the free end is replaced by the node: a point added would be too close to the node of the free end,
        -- which would be used again by the triggers
        UPDATE road_graph.edges AS e
        SET geom = CASE
            WHEN ST_DWithin(free_end, target_node.geom, node_tolerance) AND _params->>'side' = 'start'
                THEN ST_SetPoint(e.geom, 0, target_node.geom)
            WHEN ST_DWithin(free_end, target_node.geom, node_tolerance)
                THEN ST_SetPoint(e.geom, ST_NPoints(e.geom) - 1, target_node.geom)
            WHEN _params->>'side' = 'start' THEN ST_AddPoint(e.geom, target_node.geom, 0)
            ELSE ST_AddPoint(e.geom, target_node.geom)
        END
        WHERE e.id = edge.id
        ;
        -- Delete the node of the free end, which is not used anymore
        DELETE FROM road_graph.nodes AS n
        WHERE n.id = free_node_id
        AND NOT EXISTS (
            SELECT 1
            FROM road_graph.edges AS e
            WHERE n.id IN (e.start_node, e.end_node)
        )
        ;
    ELSIF ST_DWithin(free_end, target, node_tolerance) THEN
        -- The free end is less than 50 cm from the other edge: move the node of the free end to the point to join.
        -- The triggers move the free end with the node, and split the other edge at the node.
        -- The variables force the split even if the node does not move (the point to join is rounded to 10 cm),
        -- and even if the other edge must not be cut (see after_node_insert_or_update)
        SET LOCAL road.graph.edge.update.touching.node = 'yes';
        SET LOCAL road.graph.node.edge.extremity = 'yes';
        UPDATE road_graph.nodes AS n
        SET geom = target
        WHERE n.id = free_node_id
        ;
        SET LOCAL road.graph.edge.update.touching.node = 'no';
        SET LOCAL road.graph.node.edge.extremity = 'no';
    ELSE
        -- Add the point to join at the free end of the edge:
        -- the triggers move the node of the free end to this point, and split the other edge there
        UPDATE road_graph.edges AS e
        SET geom = CASE
            WHEN _params->>'side' = 'start' THEN ST_AddPoint(e.geom, target, 0)
            ELSE ST_AddPoint(e.geom, target)
        END
        WHERE e.id = edge.id
        ;
    END IF;

    -- Check the free end is now connected to another edge.
    -- If not, the exception cancels the changes of this fix (see fix_graph_issue)
    IF NOT EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        JOIN road_graph.edges AS o
            ON o.id != e.id
            AND CASE WHEN _params->>'side' = 'start' THEN e.start_node ELSE e.end_node END
                IN (o.start_node, o.end_node)
        WHERE e.id = edge.id
    ) THEN
        RAISE EXCEPTION 'The edge % could not be connected to the other edge', edge.id;
    END IF;

    RETURN jsonb_build_object(
        'status', 'success',
        'message', format(
            'The edge %s has been extended by %s m to the other edge',
            edge.id, round(ST_Distance(free_end, target)::numeric, 2)
        )
    );
END;
$$;


-- FUNCTION fix_graph_extend_edge(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_extend_edge(_params jsonb) IS 'Action extend_edge run by the function fix_graph_issue, to fix the issues of the check G02:
extend an edge from its free end to the point to join on another edge.

The parameter _params must contain the edge id, the side of the free end (start or end),
the free end and the point to join as EWKT:
{"edge_id": 12, "side": "end", "point": "SRID=2154;POINT(x y)", "target": "SRID=2154;POINT(x y)"}.
When the point to join is the start or end point of the other edge, the free end is connected to its node,
and the node of the free end is deleted. Else, when the free end is less than 50 cm from the other edge,
the node of the free end is moved to the point to join. Else, the point to join is added at the free end of the edge,
and the triggers move the node of the free end to this point. In the two last cases, the triggers split the other edge there.
If the free end is not connected to another edge afterwards, an exception is raised:
the function fix_graph_issue cancels the changes and returns an error.

It returns a JSON object with the keys status (success, or skipped if the edge does not end at the given point anymore,
or is already connected there) and message.';


-- fix_graph_issue(text, jsonb)
CREATE FUNCTION road_graph.fix_graph_issue(_fix_action text, _params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    SET jit TO 'off'
    AS $_$
DECLARE
    schema_name text;
    sql_text text;
    result jsonb;
BEGIN
    -- The issues must be fixed in an editing session:
    -- the name of the schema of the edges table is replaced when the function is installed in the editing schema
    SELECT n.nspname
    INTO schema_name
    FROM pg_class AS c
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE c.oid = 'road_graph.edges'::regclass
    ;
    IF schema_name = 'road_graph' THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', 'The road graph issues must be fixed in an editing session, '
                || 'with the function road_graph_editing.fix_graph_issue'
        );
    END IF;

    -- Check the action is known
    IF NOT EXISTS (
        SELECT 1
        FROM "road_graph".glossary_graph_check AS g
        WHERE _fix_action = ANY(g.fix_actions)
    ) THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', format('Unknown action to fix the road graph: %L', _fix_action)
        );
    END IF;

    -- Run the function of the action, named fix_graph_ followed by the action name
    -- It returns a JSON object with the keys status (success, skipped or error) and message
    -- An error does not stop the fixes of the other issues: the changes of this action are cancelled
    sql_text = format('SELECT road_graph.%I($1)', 'fix_graph_' || _fix_action);
    BEGIN
        EXECUTE sql_text
        INTO result
        USING Coalesce(_params, '{}'::jsonb);
    EXCEPTION WHEN OTHERS THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', SQLERRM
        );
    END;

    RETURN result;
END;
$_$;


-- FUNCTION fix_graph_issue(_fix_action text, _params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_issue(_fix_action text, _params jsonb) IS 'Fix an issue of the road graph found by the function check_graph, with the given action and parameters.

The issues must be fixed in an editing session: the function only works in the editing schema,
with road_graph_editing.fix_graph_issue. It runs the function named fix_graph_ followed by the action name.

The issue may have been fixed by a previous action, for example when several issues concern the same edges:
the action then does nothing and returns the status skipped. If the action fails, its changes are cancelled
and the status error is returned with the error message.

It returns a JSON object with the keys status (success, skipped or error) and message.';


-- fix_graph_mark_as_bridge(jsonb)
CREATE FUNCTION road_graph.fix_graph_mark_as_bridge(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    -- Maximum distance between the edges and the crossing point
    tolerance real = 0.50;
    cut_point geometry;
    marked_ids integer[];
BEGIN
    cut_point = ST_GeomFromEWKT(_params->>'point');
    IF cut_point IS NULL THEN
        RETURN jsonb_build_object('status', 'error', 'message', 'The parameter point is missing');
    END IF;

    -- Set no_intersection_cutting to True for the given edge, or for all the given edges,
    -- if they still pass by the crossing point
    WITH marked AS (
        UPDATE road_graph.edges AS e
        SET no_intersection_cutting = True
        WHERE ST_DWithin(e.geom, cut_point, tolerance)
        AND NOT Coalesce(e.no_intersection_cutting, False)
        AND (
            CASE
                WHEN _params ? 'edge_id' THEN e.id = (_params->>'edge_id')::integer
                ELSE e.id IN (SELECT jsonb_array_elements_text(_params->'edge_ids')::integer)
            END
        )
        RETURNING e.id
    )
    SELECT array_agg(m.id ORDER BY m.id)
    INTO marked_ids
    FROM marked AS m
    ;

    IF marked_ids IS NULL THEN
        RETURN jsonb_build_object('status', 'skipped', 'message', 'No edge to mark at this point');
    END IF;

    RETURN jsonb_build_object(
        'status', 'success',
        'message', format(
            'The field no_intersection_cutting has been set to True for the edges %s',
            array_to_string(marked_ids, ', ')
        )
    );
END;
$$;


-- FUNCTION fix_graph_mark_as_bridge(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_mark_as_bridge(_params jsonb) IS 'Action mark_as_bridge run by the function fix_graph_issue, to fix the issues of the check G01
when the edges must not be connected, for example on a bridge or in a tunnel.

It sets the field no_intersection_cutting to True for the edges passing by the crossing point:
the given edge if the parameter _params contains edge_id, or else all the edges of edge_ids:
{"point": "SRID=2154;POINT(x y)", "edge_ids": [12, 34], "edge_id": 12}.

It returns a JSON object with the keys status (success, or skipped if the edges are already marked) and message.';


-- fix_graph_merge_nodes(jsonb)
CREATE FUNCTION road_graph.fix_graph_merge_nodes(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    keep_node record;
    remove_node record;
BEGIN
    -- Nodes to keep and to remove
    SELECT n.*
    INTO keep_node
    FROM road_graph.nodes AS n
    WHERE n.id = (_params->>'keep_node_id')::integer
    ;
    SELECT n.*
    INTO remove_node
    FROM road_graph.nodes AS n
    WHERE n.id = (_params->>'remove_node_id')::integer
    ;

    -- The node may have been merged or deleted by a previous fix
    IF remove_node.id IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The node %s does not exist anymore', _params->>'remove_node_id')
        );
    END IF;
    IF keep_node.id IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', format('The node to keep %s does not exist anymore', _params->>'keep_node_id')
        );
    END IF;

    -- The nodes must not be linked by an edge, which would be reduced to a point
    IF EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        WHERE (e.start_node = keep_node.id AND e.end_node = remove_node.id)
        OR (e.start_node = remove_node.id AND e.end_node = keep_node.id)
    ) THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', format('The nodes %s and %s are linked by an edge', keep_node.id, remove_node.id)
        );
    END IF;

    -- Move the start and end points of the edges of the node to remove to the node to keep:
    -- the triggers use the node to keep for these edges
    UPDATE road_graph.edges AS e
    SET geom = ST_SetPoint(e.geom, 0, keep_node.geom)
    WHERE e.start_node = remove_node.id
    ;
    UPDATE road_graph.edges AS e
    SET geom = ST_SetPoint(e.geom, ST_NPoints(e.geom) - 1, keep_node.geom)
    WHERE e.end_node = remove_node.id
    ;

    -- Delete the node to remove, which has no edge anymore
    DELETE FROM road_graph.nodes AS n
    WHERE n.id = remove_node.id
    AND NOT EXISTS (
        SELECT 1
        FROM road_graph.edges AS e
        WHERE remove_node.id IN (e.start_node, e.end_node)
    )
    ;

    RETURN jsonb_build_object(
        'status', 'success',
        'message', format('The node %s has been merged into the node %s', remove_node.id, keep_node.id)
    );
END;
$$;


-- FUNCTION fix_graph_merge_nodes(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_merge_nodes(_params jsonb) IS 'Action merge_nodes run by the function fix_graph_issue, to fix the issues of the check G03:
merge two nodes close to each other.

The parameter _params must contain the ids of the node to keep and of the node to remove:
{"keep_node_id": 12, "remove_node_id": 34}.
The start and end points of the edges of the node to remove are moved to the node to keep,
then the node to remove is deleted.

It returns a JSON object with the keys status (success, skipped if the node to remove does not exist anymore,
or error if the nodes are linked by an edge) and message.';


-- fix_graph_move_marker(jsonb)
CREATE FUNCTION road_graph.fix_graph_move_marker(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    marker record;
    edge record;
BEGIN
    -- The marker and the edge may have been modified by a previous fix
    SELECT m.*
    INTO marker
    FROM road_graph.markers AS m
    WHERE m.id = (_params->>'marker_id')::integer
    ;
    IF marker.id IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The marker %s does not exist anymore', _params->>'marker_id')
        );
    END IF;
    SELECT e.*
    INTO edge
    FROM road_graph.edges AS e
    WHERE e.id = (_params->>'edge_id')::integer
    AND e.road_code = marker.road_code
    AND ST_DWithin(ST_StartPoint(e.geom), ST_GeomFromEWKT(_params->>'point'), 0.01)
    ;
    IF edge.id IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The edge %s does not start anymore at the given point', _params->>'edge_id')
        );
    END IF;
    IF ST_DWithin(marker.geom, ST_StartPoint(edge.geom), 0.01) THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format('The marker %s is already at the start of the road', marker.id)
        );
    END IF;

    -- Move the marker to the start of the edge: the triggers calculate again the references of the road
    UPDATE road_graph.markers AS m
    SET geom = ST_StartPoint(edge.geom)
    WHERE m.id = marker.id
    ;

    RETURN jsonb_build_object(
        'status', 'success',
        'message', format(
            'The marker %s of the road %s has been moved by %s m to the start of the road',
            marker.code, marker.road_code, round(ST_Distance(marker.geom, ST_StartPoint(edge.geom))::numeric, 2)
        )
    );
END;
$$;


-- FUNCTION fix_graph_move_marker(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_move_marker(_params jsonb) IS 'Action move_marker run by the function fix_graph_issue, to fix the issues of the check G10:
move the first marker of a road to the start of the road.

The parameter _params must contain the ids of the marker and of the first edge of the road,
and the start point of the edge as EWKT: {"marker_id": 12, "edge_id": 34, "point": "SRID=2154;POINT(x y)"}.
The marker is moved to the start point of the edge: the triggers calculate again the references of the road.

It returns a JSON object with the keys status (success, skipped if the marker does not exist anymore,
is already at the start of the road, or if the edge does not start at the given point anymore) and message.';


-- fix_graph_relink_edges(jsonb)
CREATE FUNCTION road_graph.fix_graph_relink_edges(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    issue record;
    link record;
    relinked_ids integer[];
    blocking_issues text;
BEGIN
    IF _params->>'road_code' IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', 'The parameter road_code is needed'
        );
    END IF;

    -- Wrong links of the road, found again: they may have been fixed by a previous fix
    SELECT i.*
    INTO issue
    FROM road_graph.check_graph_edge_links(ARRAY[_params->>'road_code'], NULL) AS i
    ;
    IF issue.road_code IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format(
                'The previous and next edges of the road %s are consistent with the geometry', _params->>'road_code'
            )
        );
    END IF;

    -- Set the expected previous and next edges. The references are not calculated by the triggers
    -- after each update, but once for the whole road at the end
    PERFORM set_config('road.graph.edge.ref.calc.disabled', 'yes', true);
    FOR link IN
        SELECT
            (l->>'edge_id')::integer AS edge_id,
            (l->>'expected_previous_edge_id')::integer AS previous_edge_id,
            (l->>'expected_next_edge_id')::integer AS next_edge_id
        FROM jsonb_array_elements(issue.details->'links') AS l
    LOOP
        UPDATE road_graph.edges AS e
        SET previous_edge_id = link.previous_edge_id, next_edge_id = link.next_edge_id
        WHERE e.id = link.edge_id
        AND (e.previous_edge_id, e.next_edge_id) IS DISTINCT FROM (link.previous_edge_id, link.next_edge_id)
        ;
        relinked_ids = relinked_ids || link.edge_id;
    END LOOP;
    PERFORM set_config('road.graph.edge.ref.calc.disabled', 'no', true);
    PERFORM road_graph.update_edge_references(issue.road_code, NULL);

    -- Check the links are now consistent with the geometry.
    -- If not, the exception cancels the changes of this fix (see fix_graph_issue)
    IF EXISTS (SELECT 1 FROM road_graph.check_graph_edge_links(ARRAY[issue.road_code], NULL)) THEN
        -- Issues of the road preventing to order its edges: reversed edges (G05) and branches (G07)
        SELECT string_agg(
            format(
                '%s%s (edges %s)',
                b.check_code,
                CASE WHEN b.node_ids IS NOT NULL THEN format(' at the node %s', array_to_string(b.node_ids, ', ')) END,
                array_to_string(b.edge_ids, ', ')
            ),
            ', ' ORDER BY b.check_code, b.edge_ids
        )
        INTO blocking_issues
        FROM (
            SELECT r.check_code, r.node_ids, r.edge_ids
            FROM road_graph.check_graph_reversed_edges(ARRAY[issue.road_code], NULL) AS r
            UNION ALL
            SELECT r.check_code, r.node_ids, r.edge_ids
            FROM road_graph.check_graph_road_branches(ARRAY[issue.road_code], NULL) AS r
        ) AS b
        ;
        RAISE EXCEPTION
            'The previous and next edges of the road % are still inconsistent with the geometry: %',
            issue.road_code,
            CASE
                WHEN blocking_issues IS NOT NULL THEN format('fix first the issues %s', blocking_issues)
                ELSE 'fix the issues of the checks G05 and G07 first'
            END;
    END IF;

    RETURN jsonb_build_object(
        'status', 'success',
        'message', format(
            'The previous and next edges of the edges %s of the road %s have been set from the geometry',
            array_to_string(relinked_ids, ', '), issue.road_code
        )
    );
END;
$$;


-- FUNCTION fix_graph_relink_edges(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_relink_edges(_params jsonb) IS 'Action relink_edges run by the function fix_graph_issue, to fix the issues of the check G06:
set the previous and next edges of the edges of a road from the geometry.

The parameter _params must contain the road code: {"road_code": "D12"}.
The wrong links of the road are found again with the check G06, then the expected previous and next edges are set,
and the references of the road are calculated again.

If the links are still inconsistent, for example because of reversed edges (G05) or of a branch of the road (G07),
the error message gives these issues, with their nodes and edges.

It returns a JSON object with the keys status (success, skipped if the links are consistent with the geometry,
or error) and message.';


-- fix_graph_reverse_edges(jsonb)
CREATE FUNCTION road_graph.fix_graph_reverse_edges(_params jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    issue_edge_ids integer[];
    road_codes text[];
    check_options jsonb;
    reversed_ids integer[];
    reversed_edge_id integer;
BEGIN
    -- Edges given by the issue
    SELECT array_agg(x::integer)
    INTO issue_edge_ids
    FROM jsonb_array_elements_text(_params->'edge_ids') AS x
    ;
    IF issue_edge_ids IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', 'The parameter edge_ids is needed'
        );
    END IF;

    -- Options of the check G05 set by the administrator, to find the reversed edges like the check
    SELECT g.default_options
    INTO check_options
    FROM "road_graph".glossary_graph_check AS g
    WHERE g.code = 'G05'
    ;

    -- The edges still in the opposite direction of their road:
    -- the edges may have been reversed, split or merged by a previous fix
    SELECT array_agg(DISTINCT e.road_code)
    INTO road_codes
    FROM road_graph.edges AS e
    WHERE e.id = ANY(issue_edge_ids)
    ;
    SELECT array_agg(DISTINCT x ORDER BY x)
    INTO reversed_ids
    FROM road_graph.check_graph_reversed_edges(road_codes, check_options) AS i,
    unnest(i.edge_ids) AS x
    WHERE x = ANY(issue_edge_ids)
    ;
    IF reversed_ids IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format(
                'The edges %s are not in the opposite direction of their road anymore',
                array_to_string(issue_edge_ids, ', ')
            )
        );
    END IF;

    -- Reverse the edges one by one: the triggers swap the start and end nodes of each edge,
    -- and calculate again its previous and next edges and the references of its road
    FOREACH reversed_edge_id IN ARRAY reversed_ids LOOP
        UPDATE road_graph.edges AS e
        SET geom = ST_Reverse(e.geom)
        WHERE e.id = reversed_edge_id
        ;
    END LOOP;

    -- Check the edges are now in the direction of their road.
    -- If not, the exception cancels the changes of this fix (see fix_graph_issue)
    IF EXISTS (
        SELECT 1
        FROM road_graph.check_graph_reversed_edges(road_codes, check_options) AS i
        WHERE i.edge_ids && reversed_ids
    ) THEN
        RAISE EXCEPTION 'The edges % are still in the opposite direction of their road after being reversed',
            array_to_string(reversed_ids, ', ');
    END IF;

    RETURN jsonb_build_object(
        'status', 'success',
        'message', format('The edges %s have been reversed', array_to_string(reversed_ids, ', '))
    );
END;
$$;


-- FUNCTION fix_graph_reverse_edges(_params jsonb)
COMMENT ON FUNCTION road_graph.fix_graph_reverse_edges(_params jsonb) IS 'Action reverse_edges run by the function fix_graph_issue, to fix the issues of the check G05:
reverse the edges in the opposite direction of their road.

The parameter _params must contain the ids of the edges: {"edge_ids": [12, 34]}.
Only the edges still found by the check G05 are reversed, one by one: the triggers swap their start and end nodes,
and calculate again their previous and next edges and the references of their road.

It returns a JSON object with the keys status (success, skipped if the edges are not in the opposite direction
of their road anymore, or error) and message.';


-- fix_stored_graph_issue(integer, text, jsonb, boolean)
CREATE FUNCTION road_graph.fix_stored_graph_issue(_issue_id integer, _fix_action text DEFAULT NULL::text, _fix_params jsonb DEFAULT NULL::jsonb, _refresh boolean DEFAULT true) RETURNS jsonb
    LANGUAGE plpgsql
    SET jit TO 'off'
    AS $$
DECLARE
    issue record;
    result jsonb;
    issue_road_codes text[];
BEGIN
    SELECT g.*
    INTO issue
    FROM road_graph.graph_issues AS g
    WHERE g.id = _issue_id
    ;
    IF issue.id IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'skipped',
            'message', format(
                'The issue %s is not found anymore: it has been fixed, or the checks have been run again',
                _issue_id
            )
        );
    END IF;
    IF Coalesce(_fix_action, issue.fix_action) IS NULL THEN
        RETURN jsonb_build_object(
            'status', 'error',
            'message', format('The issue %s has no fix action: it must be fixed manually', _issue_id)
        );
    END IF;

    -- Fix the issue with its fix action, or with the given one, and store the result
    result = road_graph.fix_graph_issue(
        Coalesce(_fix_action, issue.fix_action),
        Coalesce(_fix_params, issue.fix_params, '{}'::jsonb)
    );
    UPDATE road_graph.graph_issues AS g
    SET
        fix_action = Coalesce(_fix_action, g.fix_action),
        fix_params = Coalesce(_fix_params, g.fix_params),
        fix_status = result->>'status',
        fix_message = result->>'message'
    WHERE g.id = _issue_id
    ;

    -- Check again the roads of the issue, unless the fix failed: the fixed issue is deleted,
    -- and the new issues of these roads are added, for example a useless node after merging two nodes
    IF _refresh AND result->>'status' != 'error' THEN
        SELECT array_agg(DISTINCT r.road_code ORDER BY r.road_code)
        INTO issue_road_codes
        FROM (
            SELECT issue.road_code
            UNION ALL
            SELECT jsonb_array_elements_text(Coalesce(issue.details->'road_codes', '[]'::jsonb))
        ) AS r
        WHERE r.road_code IS NOT NULL
        ;
        IF issue_road_codes IS NOT NULL THEN
            PERFORM road_graph.refresh_graph_issues(NULL, issue_road_codes);
        END IF;
    END IF;

    RETURN result;
END;
$$;


-- FUNCTION fix_stored_graph_issue(_issue_id integer, _fix_action text, _fix_params jsonb, _refresh boolean)
COMMENT ON FUNCTION road_graph.fix_stored_graph_issue(_issue_id integer, _fix_action text, _fix_params jsonb, _refresh boolean) IS 'Fix an issue stored in the table graph_issues of the editing session, with the function fix_graph_issue.

The issue is fixed with its fix action and parameters, or with the given ones, for example when the user chooses another fix.
The result is stored in the fields fix_status and fix_message of the issue.

If _refresh is True and the fix did not fail, the roads of the issue are checked again with the function refresh_graph_issues:
the fixed issue is deleted, and the new issues of these roads are added.

It returns a JSON object with the keys status (success, skipped or error) and message.';


-- get_current_setting(text, text)
CREATE FUNCTION road_graph.get_current_setting(setting_name text, default_value text) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    setting_value text;
BEGIN
    -- Get current setting value, if not set return default value
    setting_value = coalesce(nullif(current_setting(setting_name, true), ''), default_value);

    RETURN setting_value;
END;
$$;


-- FUNCTION get_current_setting(setting_name text, default_value text)
COMMENT ON FUNCTION road_graph.get_current_setting(setting_name text, default_value text) IS 'Get a PostgreSQL current setting, with a default value if the setting is not set or is invalid.
The function is used to have a single point of maintenance for getting settings.';


-- get_downstream_multilinestring_from_reference(text, integer, real)
CREATE FUNCTION road_graph.get_downstream_multilinestring_from_reference(_road_code text, _marker_code integer, _abscissa real) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    marker record;
    closest_edge record;
    merged_downstream_edges geometry(MULTILINESTRING, 2154);
    downstream_road geometry(MULTILINESTRING, 2154);
    raise_notice text;
BEGIN
    raise_notice = coalesce(current_setting('road.graph.raise.notice', true), 'no');

    -- Get marker
    -- We must control the marker abscissa
    -- and compare it with the desired abscissa
    -- to be able to manage the virtual markers
    SELECT INTO marker
        m.id, m.abscissa, m.geom
    FROM
        road_graph.markers AS m
    WHERE True
    -- same road
    AND m.road_code = _road_code
    -- marker code
    AND m.code = _marker_code
    -- marker abscissa must be below given abscissa
    -- so that it is before the given reference
    AND m.abscissa <= _abscissa
    -- get the marker with bigger abscissa
    -- to keep the closest marker before the given reference
    ORDER BY m.abscissa DESC
    LIMIT 1
    ;

    IF raise_notice = 'yes' THEN
        RAISE NOTICE 'Marker found with code % for road % = id %', _marker_code, _road_code, marker.id;
    END IF;

    IF marker IS NULL THEN
        IF raise_notice = 'yes' THEN
            RAISE NOTICE 'Marker cannot be found with code % for road %', _marker_code, _road_code;
        END IF;
        RETURN NULL;
    END IF;

    -- find closest edge from marker and keep only the downstream part
    -- from the projected point
    WITH get_closest_edge AS (
        SELECT
            e.*,
            e.geom <-> marker.geom AS distance,
            -- BEWARE: it can be a point e.g if the marker is at the end of the edge
            -- it why we do not cast with
            -- It could also be an empty geometry
            ST_LineSubstring(
                e.geom,
                ST_LineLocatePoint(e.geom, marker.geom),
                1
            )
            AS sub_geom
        FROM
            road_graph.edges AS e
        WHERE True
        -- same road
        AND e.road_code = _road_code
        ORDER BY distance, start_cumulative
        LIMIT 1
    )
    SELECT INTO closest_edge
        e.id, e.road_code, e.start_node, e.end_node,
        e.start_marker, e.start_abscissa, e.start_cumulative,
        e.end_marker, e.end_abscissa, e.end_cumulative,
        e.geom, e.previous_edge_id, e.next_edge_id,
        distance,
        (CASE
            WHEN GeometryType(sub_geom) = 'POINT'
                THEN ST_MakeLine(sub_geom, sub_geom)::geometry(LINESTRING, 2154)
            ELSE
                CASE
                    -- If the geometry is empty, we take the closest edge end point
                    WHEN ST_IsEmpty(sub_geom)
                        THEN ST_MakeLine(ST_EndPoint(e.geom), ST_EndPoint(e.geom))::geometry(LINESTRING, 2154)
                    ELSE sub_geom
                END
        END)::geometry(LINESTRING, 2154) AS sub_geom
    FROM get_closest_edge AS e
    ;
    IF closest_edge IS NULL THEN
        IF raise_notice = 'yes' THEN
            RAISE NOTICE 'Closest edge from given marker % cannot be found for road %', _marker_code, _road_code;
        END IF;
        RETURN NULL;
    END IF;
    IF raise_notice = 'yes' THEN
        RAISE NOTICE 'Closest edge found: id = %', closest_edge.id;
        RAISE NOTICE 'Closest edge found: sub_geom = %', ST_AsText(closest_edge.sub_geom);
    END IF;

    -- Merge all linestrings for the given road
    -- after the closest edge
    -- ordered by edge order (we use the next_edge_id to calculate the edges order)
    WITH ordered_ids AS (
        SELECT *
        FROM road_graph.get_ordered_edges(_road_code, closest_edge.id, 'downstream')
    )
    SELECT INTO merged_downstream_edges
        -- ids
        -- array_agg(e.id ORDER BY o.edge_order) AS ids,
        -- geometries of downstream edges
        ST_Collect(e.geom ORDER BY o.edge_order) AS geom
    FROM
        road_graph.edges AS e
    INNER JOIN ordered_ids AS o ON e.id = o.id
    WHERE True
    -- same road code
    AND e.road_code = _road_code
    -- not the closest edge
    AND e.id != closest_edge.id
    -- downstream compared to closest edge
    AND e.start_marker >= closest_edge.end_marker
    AND e.start_cumulative >= closest_edge.end_cumulative
    GROUP BY e.road_code
    ;

    -- Build the linestring
    IF merged_downstream_edges IS NULL THEN
        -- There is no edges after the closest edge
        -- We just need to use the splitted closest edge geometry
        -- RAISE NOTICE 'Downstream edges cannot be found for given marker %', _marker_code;
        downstream_road = ST_Multi(closest_edge.sub_geom);
    ELSE
        -- There are some edges after the closest edge
        -- We must merge the splitted closest edge and the downstream edges
        SELECT INTO downstream_road
            --ST_LineMerge(
            -- ST_LineMerge cannot be used as it creates a valid multilinestring
            -- but will not preserve order of the parts.
            -- So the final geometry could be reversed when adding measure in the next step
            -- even with the new "directed" parameter which concerns segments and not parts
            ST_CollectionExtract(
                -- even if ST_Collect collects 2 multiilnestrings
                -- we must extract only 2 to be able to get a multilinestring as result
                ST_Collect(geom ORDER BY merge_order),
                --extract lines
                2
            )
            AS geom
        FROM
        (
            SELECT
                1::int AS merge_order,
                -- We need to transform sub geom into multilinestring
                -- to have only multilinestrings in the collected result
                ST_Multi(closest_edge.sub_geom) AS geom
            UNION ALL
            SELECT
                2::int AS merge_order,
                merged_downstream_edges AS geom
        ) AS foo
        ;
    END IF;
    IF raise_notice = 'yes' THEN
        RAISE NOTICE 'Merge downstream edges  %', ST_AsText(downstream_road);
        RAISE NOTICE 'downstream_road length = %, _abscissa = %', ST_Length(downstream_road), _abscissa;
    END IF;

    -- Return full JSONb with parameters and computed geometry
    RETURN jsonb_build_object(
        'road_code', _road_code,
        'marker_code', _marker_code,
        'abscissa', _abscissa,
        'closest_marker_abscissa', marker.abscissa,
        'downstream_road', downstream_road
    );

END;
$$;


-- FUNCTION get_downstream_multilinestring_from_reference(_road_code text, _marker_code integer, _abscissa real)
COMMENT ON FUNCTION road_graph.get_downstream_multilinestring_from_reference(_road_code text, _marker_code integer, _abscissa real) IS 'Returns a JSON object with the given references and the MULTILINESTRING downstream road from given references to the road end.';


-- get_edge_links_cycle(integer, integer, integer)
CREATE FUNCTION road_graph.get_edge_links_cycle(_edge_id integer, _previous_edge_id integer, _next_edge_id integer) RETURNS integer[]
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


-- FUNCTION get_edge_links_cycle(_edge_id integer, _previous_edge_id integer, _next_edge_id integer)
COMMENT ON FUNCTION road_graph.get_edge_links_cycle(_edge_id integer, _previous_edge_id integer, _next_edge_id integer) IS 'Find the cycle created by the given previous and next edges of an edge, if any.

The next edges are followed from the given next edge, and the previous edges from the given previous edge,
using the stored links of the other edges. The given edge itself is not read from the table:
the function can be used in a BEFORE trigger, before the links of the edge are stored.

It returns the ids of the edges of the cycle, ending with the given edge, or NULL if there is no cycle.
';


-- get_edge_references(integer, boolean)
CREATE FUNCTION road_graph.get_edge_references(_edge_id integer, _use_cache boolean DEFAULT false) RETURNS json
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


-- FUNCTION get_edge_references(_edge_id integer, _use_cache boolean)
COMMENT ON FUNCTION road_graph.get_edge_references(_edge_id integer, _use_cache boolean) IS 'Return the references of the given edge start and end point.
The points are located on the part of the road made by the edge: the end of the last edge of a road ending
on itself, or of a roundabout, gets the length of the road, and not the references of its first passage.
Could be used to UPDATE the edges of a road.
By default does not use road object cache store in a temporary table.
This behaviour can be overriden by setting _use_cache TO True;
';


-- get_editing_session_impacts(integer)
CREATE FUNCTION road_graph.get_editing_session_impacts(_editing_session_id integer) RETURNS jsonb
    LANGUAGE sql
    AS $$
    WITH
    logged AS (
        SELECT i.item, l.key::integer AS id, l.value AS op
        FROM
            "road_graph".editing_sessions AS es,
            unnest(ARRAY['edges', 'markers']) AS i(item),
            jsonb_each_text(Coalesce(es.logged_ids->i.item, '{}'::jsonb)) AS l
        WHERE es.id = _editing_session_id
    ),
    -- Only the edges whose geometry or road has changed.
    -- The edges only updated by the calculation of their references are not taken into account
    modified_edges AS (
        SELECT l.id
        FROM logged AS l
        LEFT JOIN "road_graph".edges AS o
            ON o.id = l.id
        LEFT JOIN road_graph_editing.edges AS n
            ON n.id = l.id AND l.op != 'D'
        WHERE l.item = 'edges'
        AND (
            o.id IS NULL OR n.id IS NULL
            OR o.road_code != n.road_code
            OR NOT ST_Equals(o.geom, n.geom)
        )
    ),
    -- The modified edges before (production schema) and after (editing schema) the modifications
    all_edges AS (
        SELECT 'old' AS version, e.road_code, e.geom,
            e.start_marker, e.start_abscissa, e.end_marker
        FROM "road_graph".edges AS e
        JOIN modified_edges AS m ON m.id = e.id
        UNION ALL
        SELECT 'new' AS version, e.road_code, e.geom,
            e.start_marker, e.start_abscissa, e.end_marker
        FROM road_graph_editing.edges AS e
        JOIN modified_edges AS m ON m.id = e.id
    ),
    -- The modified markers before and after the modifications
    all_markers AS (
        SELECT m.road_code, m.code
        FROM "road_graph".markers AS m
        JOIN logged AS l ON l.item = 'markers' AND l.id = m.id
        UNION
        SELECT m.road_code, m.code
        FROM road_graph_editing.markers AS m
        JOIN logged AS l ON l.item = 'markers' AND l.id = m.id AND l.op != 'D'
    ),
    roads AS (
        SELECT DISTINCT a.road_code FROM all_edges AS a
        UNION
        SELECT DISTINCT m.road_code FROM all_markers AS m
    ),
    edges_impacts AS (
        SELECT
            r.road_code,
            (
                SELECT ST_Union(a.geom) FROM all_edges AS a
                WHERE a.road_code = r.road_code AND a.version = 'old'
            ) AS old_geom,
            (
                SELECT ST_Union(a.geom) FROM all_edges AS a
                WHERE a.road_code = r.road_code AND a.version = 'new'
            ) AS new_geom,
            (
                SELECT Coalesce(sum(ST_Length(a.geom)), 0) FROM all_edges AS a
                WHERE a.road_code = r.road_code AND a.version = 'old'
            ) AS old_length,
            (
                SELECT Coalesce(sum(ST_Length(a.geom)), 0) FROM all_edges AS a
                WHERE a.road_code = r.road_code AND a.version = 'new'
            ) AS new_length,
            -- First modified point: the least start references of the modified edges
            (
                SELECT jsonb_build_array(a.start_marker, a.start_abscissa) FROM all_edges AS a
                WHERE a.road_code = r.road_code
                ORDER BY a.start_marker, a.start_abscissa
                LIMIT 1
            ) AS start_reference,
            (
                SELECT max(a.end_marker) FROM all_edges AS a
                WHERE a.road_code = r.road_code
            ) AS end_marker_code,
            -- The references are not calculated for some edges, for example the roundabouts
            (
                SELECT bool_or(a.start_marker IS NULL OR a.start_abscissa IS NULL OR a.end_marker IS NULL)
                FROM all_edges AS a
                WHERE a.road_code = r.road_code
            ) AS null_references
        FROM roads AS r
    ),
    markers_impacts AS (
        -- For each modified marker: its code and the code of the previous marker
        SELECT
            m.road_code,
            jsonb_agg(
                jsonb_build_array(
                    Coalesce(
                        (
                            SELECT max(p.code) FROM (
                                SELECT x.code FROM "road_graph".markers AS x
                                WHERE x.road_code = m.road_code AND x.code < m.code
                                UNION ALL
                                SELECT x.code FROM road_graph_editing.markers AS x
                                WHERE x.road_code = m.road_code AND x.code < m.code
                            ) AS p
                        ),
                        -1
                    ),
                    m.code
                )
            ) AS marker_ranges
        FROM all_markers AS m
        GROUP BY m.road_code
    )
    SELECT
        jsonb_agg(
            jsonb_build_object(
                'road_code', e.road_code,
                'whole_road', Coalesce(e.null_references, false),
                -- The geometry of the road has not changed when the edges have only been split
                'geometry_changed', (
                    (e.old_geom IS NOT NULL OR e.new_geom IS NOT NULL)
                    AND NOT Coalesce(
                        abs(e.old_length - e.new_length) < 0.01
                        AND ST_HausdorffDistance(e.old_geom, e.new_geom) < 0.1,
                        false
                    )
                ),
                'start_marker_code', e.start_reference->0,
                'start_abscissa', e.start_reference->1,
                'end_marker_code', e.end_marker_code,
                'near_geom', encode(ST_AsEWKB(ST_Collect(ARRAY[e.old_geom, e.new_geom])), 'hex'),
                'marker_ranges', Coalesce(m.marker_ranges, '[]'::jsonb)
            )
        )
    FROM edges_impacts AS e
    LEFT JOIN markers_impacts AS m
        ON m.road_code = e.road_code
    ;
$$;


-- FUNCTION get_editing_session_impacts(_editing_session_id integer)
COMMENT ON FUNCTION road_graph.get_editing_session_impacts(_editing_session_id integer) IS 'Get the impacts of the given editing session on the roads, to update only the managed objects which may be impacted.
It must be run before the merge of the editing session, since it compares the production and editing data.
It returns a JSON array with one object per impacted road:
* road_code,
* whole_road: true if all the objects of the road must be updated (references not calculated for the modified edges, for example for the roundabouts),
* geometry_changed: false if the edges have only been split, or if only their attributes have changed,
* start_marker_code & start_abscissa: the references of the first modified point,
* end_marker_code: the last marker of the modified edges,
* near_geom: the modified edges geometries, before and after the modifications, as hexadecimal EWKB,
* marker_ranges: for each modified marker, the code of the previous marker and its code.
The function get_managed_objects_impacts_filter uses this JSON to filter the managed objects to update.';


-- get_geometry_reference_point(geometry)
CREATE FUNCTION road_graph.get_geometry_reference_point(_geom geometry) RETURNS geometry
    LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
    SET search_path TO 'public'
    AS $$
DECLARE
    reference_point geometry;
BEGIN
    IF _geom IS NULL OR ST_IsEmpty(_geom) THEN
        RETURN NULL;
    END IF;

    -- Point: the point itself. Multipoint: its first point
    IF ST_Dimension(_geom) = 0 THEN
        RETURN ST_GeometryN(_geom, 1);
    END IF;

    -- Line or multiline: point at the middle of the length of its parts, without the gaps between them
    IF ST_Dimension(_geom) = 1 THEN
        WITH parts AS (
            SELECT d.n, d.geom, ST_Length(d.geom) AS part_length
            FROM ST_Dump(_geom) WITH ORDINALITY AS d(path, geom, n)
        ),
        cumulated_parts AS (
            SELECT
                p.n, p.geom, p.part_length,
                -- Length of the parts before this one
                sum(p.part_length) OVER (ORDER BY p.n) - p.part_length AS start_length,
                sum(p.part_length) OVER () / 2 AS half_length
            FROM parts AS p
        )
        SELECT INTO reference_point
            ST_LineInterpolatePoint(
                c.geom,
                least(greatest((c.half_length - c.start_length) / c.part_length, 0), 1)
            )
        FROM cumulated_parts AS c
        WHERE c.part_length > 0
        AND c.start_length + c.part_length >= c.half_length
        ORDER BY c.n
        LIMIT 1
        ;

        -- Line without length: its first vertex
        RETURN Coalesce(reference_point, ST_StartPoint(ST_GeometryN(_geom, 1)));
    END IF;

    -- Other geometries: a point inside
    RETURN ST_PointOnSurface(_geom);
END;
$$;


-- FUNCTION get_geometry_reference_point(_geom geometry)
COMMENT ON FUNCTION road_graph.get_geometry_reference_point(_geom geometry) IS 'Get the reference point of a geometry, used to find its road.

It returns the point itself for a point (the first point for a multipoint), and the point at the middle
of the length of a line. For a multiline, the length is the sum of the lengths of its parts,
without the gaps between them. The middle of a line is rarely on an intersection, unlike its start.

It returns NULL for an empty geometry.';


-- get_line_extremity_reference(geometry, text, text, boolean)
CREATE FUNCTION road_graph.get_line_extremity_reference(_line geometry, _road_code text, _extremity text DEFAULT 'start'::text, _use_cache boolean DEFAULT false) RETURNS jsonb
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


-- FUNCTION get_line_extremity_reference(_line geometry, _road_code text, _extremity text, _use_cache boolean)
COMMENT ON FUNCTION road_graph.get_line_extremity_reference(_line geometry, _road_code text, _extremity text, _use_cache boolean) IS 'Calculate the references of the start or the end of a line (_extremity: start or end).

The start of a multilinestring is the start of its first part, and its end is the end of its last part.
With a road code, the extremity is located on the edge of the road closest to the line near the extremity:
when the road passes several times at the extremity, for example at the node where a road ends on itself,
the references follow the line, and not the first passage of the road.

It returns the references as get_reference_from_point.
';


-- get_managed_object_geometry_from_references(text, integer, real, integer, real, real, text)
CREATE FUNCTION road_graph.get_managed_object_geometry_from_references(_road_code text, _start_marker_code integer, _start_abscissa real, _end_marker_code integer, _end_abscissa real, _offset real, _side text) RETURNS jsonb
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
BEGIN
    -- Point
    IF _end_marker_code IS NULL THEN
        RETURN road_graph.get_road_point_from_reference(
            _road_code, _start_marker_code, _start_abscissa, _offset, _side
        );
    END IF;

    -- Line
    RETURN road_graph.get_road_substring_from_references(
        _road_code, _start_marker_code, _start_abscissa, _end_marker_code, _end_abscissa, _offset, _side
    );

EXCEPTION WHEN OTHERS THEN
    -- Do not cancel the update of all the objects because of one object
    RAISE WARNING 'The geometry of the object of the road % with the references % + % -> % + % cannot be calculated: %',
        _road_code, _start_marker_code, _start_abscissa, _end_marker_code, _end_abscissa, SQLERRM
    ;
    RETURN NULL;
END;
$$;


-- FUNCTION get_managed_object_geometry_from_references(_road_code text, _start_marker_code integer, _start_abscissa real, _end_marker_code integer, _end_abscissa real, _offset real, _side text)
COMMENT ON FUNCTION road_graph.get_managed_object_geometry_from_references(_road_code text, _start_marker_code integer, _start_abscissa real, _end_marker_code integer, _end_abscissa real, _offset real, _side text) IS 'Get the geometry of a managed object from its references, with the functions get_road_point_from_reference for a point (_end_marker_code is NULL)
or get_road_substring_from_references for a line.
It returns NULL with a warning instead of raising an exception if the geometry cannot be calculated,
for example if the end references are before the start references.';


-- get_managed_objects_impacts_filter(text, text[], text)
CREATE FUNCTION road_graph.get_managed_objects_impacts_filter(_geometry_type text, _table_cols text[], _geometry_column text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE
    AS $_$
DECLARE
    start_marker_field text;
    start_abscissa_field text;
    end_marker_field text;
    end_abscissa_field text;
    has_cumulative boolean;
BEGIN
    IF lower(_geometry_type) = 'point' THEN
        start_marker_field = 'mo.marker_code';
        start_abscissa_field = 'mo.abscissa';
        end_marker_field = 'mo.marker_code';
        end_abscissa_field = 'mo.abscissa';
        has_cumulative = 'cumulative' = ANY(_table_cols);
    ELSE
        start_marker_field = 'mo.start_marker_code';
        start_abscissa_field = 'mo.start_abscissa';
        end_marker_field = 'mo.end_marker_code';
        end_abscissa_field = 'mo.end_abscissa';
        has_cumulative = _table_cols && ARRAY['start_cumulative', 'end_cumulative']::text[];
    END IF;

    -- The objects which may be impacted are:
    -- * the objects without references,
    -- * the objects located near the modified edges,
    -- * if the geometry of the road has changed, the objects located downstream of the first modified point:
    --   up to the end of the road if the table has a cumulative field,
    --   or else up to the last marker of the modified edges, since the abscissas are measured from the markers
    -- * the objects between the previous marker and a modified marker
    RETURN format(
        $SQL$
        EXISTS (
            SELECT 1
            FROM jsonb_to_recordset($1) AS i (
                road_code text, whole_road boolean, geometry_changed boolean,
                start_marker_code integer, start_abscissa real, end_marker_code integer,
                near_geom text, marker_ranges jsonb
            )
            WHERE i.road_code = trim(mo.road_code)::text
            AND (
                i.whole_road
                OR %1$s IS NULL OR %2$s IS NULL OR %3$s IS NULL OR %4$s IS NULL
                OR ST_DWithin(mo.%5$I, ST_GeomFromEWKB(decode(i.near_geom, 'hex')), 50)
                OR (
                    i.geometry_changed
                    AND (%3$s, %4$s) >= (i.start_marker_code, i.start_abscissa)
                    AND (%6$s OR %1$s <= i.end_marker_code)
                )
                OR EXISTS (
                    SELECT 1
                    FROM jsonb_array_elements(i.marker_ranges) AS r
                    WHERE %1$s <= (r->>1)::integer AND %3$s >= (r->>0)::integer
                )
            )
        )
        $SQL$,
        start_marker_field,
        start_abscissa_field,
        end_marker_field,
        end_abscissa_field,
        _geometry_column,
        CASE WHEN has_cumulative THEN 'TRUE' ELSE 'FALSE' END
    );
END;
$_$;


-- FUNCTION get_managed_objects_impacts_filter(_geometry_type text, _table_cols text[], _geometry_column text)
COMMENT ON FUNCTION road_graph.get_managed_objects_impacts_filter(_geometry_type text, _table_cols text[], _geometry_column text) IS 'Build the SQL filter of the managed objects which may be impacted by the modifications of the road graph.
The managed table must have the alias mo, and the impacts returned by the function get_editing_session_impacts must be given as the first parameter $1 of the query.';


-- get_merged_geom_from_table_and_ids(text, text, integer[])
CREATE FUNCTION road_graph.get_merged_geom_from_table_and_ids(_schema_name text, _table_name text, _ids integer[]) RETURNS geometry
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $_$
DECLARE
    primary_key_field text;
    geometry_column text;
    sql_text text;
    merged_geom geometry(MultiPolygon, 2154);
BEGIN
    -- Return NULL if no ids are passed
    IF _ids IS NULL OR _ids = ARRAY[]::integer[] THEN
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

    -- Get geometry colmun name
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

    -- Get multi geometry of all given features ids
    sql_text = format(
        $SQL$
        SELECT
            ST_Multi(ST_Buffer(ST_Union(%1$I), 10)) AS geom
            FROM %2$I.%3$I
            WHERE %4$I IN (%5$s)
        $SQL$,
        geometry_column,
        _schema_name,
        _table_name,
        primary_key_field,
        array_to_string(_ids::text[], ', ')
    );
    EXECUTE sql_text
    INTO merged_geom
    ;

    RETURN merged_geom;
END;
$_$;


-- FUNCTION get_merged_geom_from_table_and_ids(_schema_name text, _table_name text, _ids integer[])
COMMENT ON FUNCTION road_graph.get_merged_geom_from_table_and_ids(_schema_name text, _table_name text, _ids integer[]) IS 'Compute the union geometry of all the features from a table and given feature ids';


-- get_or_create_edge_node(geometry, boolean)
CREATE FUNCTION road_graph.get_or_create_edge_node(_point geometry, _create boolean) RETURNS TABLE(node_id integer, node_geom geometry, is_created boolean)
    LANGUAGE plpgsql
    AS $$
BEGIN
    -- Get the closest node less than 0.5 m from the given start or end point of an edge,
    -- or the node with the lowest id if several nodes are at the same distance.
    -- The closest node must be used: when an edge is modified, its start or end point
    -- must stay on its node, even if another node is less than 0.5 m from it
    SELECT n.id, n.geom
    INTO node_id, node_geom
    FROM road_graph.nodes AS n
    WHERE ST_DWithin(n.geom, _point, 0.50)
    ORDER BY n.geom <-> _point, n.id
    LIMIT 1
    ;
    is_created = False;
    IF node_id IS NOT NULL THEN
        RETURN NEXT;
        RETURN;
    END IF;

    -- Create the missing node if asked
    IF _create THEN
        -- Declare that the node is the extremity of an edge:
        -- the edges under it will be split, even if their field no_intersection_cutting is True
        -- (for example a new access road arriving in the middle of a highway edge),
        -- unless the edge itself must not be cut at the intersections (see before_edge_insert_or_update):
        -- for example a road starting on a bridge above another road
        -- The variable is used by the trigger function after_node_insert_or_update
        IF road_graph.get_current_setting('road.graph.edge.no.intersection.cutting', 'no') != 'yes' THEN
            SET LOCAL road.graph.node.edge.extremity = 'yes';
        END IF;
        WITH new_node AS (
            INSERT INTO road_graph.nodes
            (geom)
            VALUES
            (_point)
            ON CONFLICT ON CONSTRAINT nodes_geom_key DO NOTHING
            RETURNING id
        )
        SELECT new_node.id
        FROM new_node
        INTO node_id
        ;
        SET LOCAL road.graph.node.edge.extremity = 'no';
        node_geom = _point;
        is_created = True;
    END IF;

    RETURN NEXT;
    RETURN;
END;
$$;


-- FUNCTION get_or_create_edge_node(_point geometry, _create boolean)
COMMENT ON FUNCTION road_graph.get_or_create_edge_node(_point geometry, _create boolean) IS 'Get the node of the given start or end point of an edge: the closest node less than 0.5 m from it,
or the node with the lowest id if several nodes are at the same distance.

If there is no node and _create is True, the node is created (its id can be NULL if a node already exists at the same place).
The edges under the created node are split, even if they must not be cut at the intersections,
unless the edge of the node must not be cut itself (session variable road.graph.edge.no.intersection.cutting).
Used by the trigger function before_edge_insert_or_update.';


-- get_ordered_edges(text, integer, text)
CREATE FUNCTION road_graph.get_ordered_edges(_road_code text, _initial_id integer DEFAULT '-1'::integer, _direction text DEFAULT 'downstream'::text) RETURNS TABLE(id integer, edge_order integer, road_code text, geom geometry)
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


-- FUNCTION get_ordered_edges(_road_code text, _initial_id integer, _direction text)
COMMENT ON FUNCTION road_graph.get_ordered_edges(_road_code text, _initial_id integer, _direction text) IS 'Get the list of edge id with order for a given road, edge and the direction (downtream or upstream). It always includes the given edge';


-- get_reference_from_point(geometry, text, boolean, integer, boolean)
CREATE FUNCTION road_graph.get_reference_from_point(_point geometry, _road_code text DEFAULT NULL::text, _use_cache boolean DEFAULT false, _edge_id integer DEFAULT NULL::integer, _last_passage boolean DEFAULT false) RETURNS jsonb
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


-- FUNCTION get_reference_from_point(_point geometry, _road_code text, _use_cache boolean, _edge_id integer, _last_passage boolean)
COMMENT ON FUNCTION road_graph.get_reference_from_point(_point geometry, _road_code text, _use_cache boolean, _edge_id integer, _last_passage boolean) IS 'Calculate the references for the given point. The second parameter _road_code allows to narrow the search to the specified road.
Since this method is heavily used and the calculation is costly, we can pass a third parameter _use_cache which allows to use a pre-generated cache (to be build before using this function).

When the road passes several times at the closest distance from the point, for example at the node
where a road ends on itself, the first passage is used.
With a road code, the parameter _edge_id gives the edge of the road on which the point must be located,
and _last_passage allows to use the last passage on this edge, for example for the end of an edge ending on its start node.
';


-- get_road_linear_objects(text)
CREATE FUNCTION road_graph.get_road_linear_objects(_road_code text) RETURNS TABLE(road_code text, simple_linestring geometry, closing_multilinestring geometry, edges_multilinestring geometry, marker_locations jsonb, edge_orders jsonb, edge_locations jsonb)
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


-- FUNCTION get_road_linear_objects(_road_code text)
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


-- get_road_point_from_reference(text, integer, real, real, text)
CREATE FUNCTION road_graph.get_road_point_from_reference(_road_code text, _marker_code integer, _abscissa real, _offset real, _side text) RETURNS jsonb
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


-- get_road_previous_marker_from_point(text, geometry, boolean, integer, boolean)
CREATE FUNCTION road_graph.get_road_previous_marker_from_point(_road_code text, _point geometry, _use_cache boolean DEFAULT false, _edge_id integer DEFAULT NULL::integer, _last_passage boolean DEFAULT false) RETURNS TABLE(id integer, road_code text, code integer, abscissa real, geom geometry, road_linestring_from_marker_to_point geometry, road_linestring_from_start_to_point geometry, closing_multilinestring geometry, is_next_edge_start_marker boolean, cumulative real)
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


-- FUNCTION get_road_previous_marker_from_point(_road_code text, _point geometry, _use_cache boolean, _edge_id integer, _last_passage boolean)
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


-- get_road_sections_from_snapped_line(geometry, real)
CREATE FUNCTION road_graph.get_road_sections_from_snapped_line(_line geometry, _tolerance real DEFAULT 1) RETURNS TABLE(road_order integer, road_code text, start_marker integer, start_abscissa real, start_cumulative real, end_marker integer, end_abscissa real, end_cumulative real, direction text, length real, geom geometry)
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
DECLARE
    line geometry;
BEGIN
    IF _line IS NULL OR ST_IsEmpty(_line) THEN
        RETURN;
    END IF;

    -- Use the road graph projection
    line = ST_Force2D(_line);
    IF ST_SRID(line) = 0 THEN
        line = ST_SetSRID(line, 2154);
    ELSIF ST_SRID(line) != 2154 THEN
        line = ST_Transform(line, 2154);
    END IF;

    RETURN QUERY
    WITH
    -- Points of each part of the line, densified
    -- to avoid long segments if the line has not been snapped on the edges
    line_points AS (
        SELECT
            coalesce(d.path[1], 1) AS part,
            coalesce(d.path[array_length(d.path, 1)], 1) AS point_index,
            d.geom
        FROM ST_DumpPoints(ST_Segmentize(ST_Multi(line), 5)) AS d
    ),
    segments AS (
        SELECT
            lp.part,
            row_number() OVER (ORDER BY lp.part, lp.point_index) AS segment_index,
            ST_MakeLine(lp.geom, lead(lp.geom) OVER (PARTITION BY lp.part ORDER BY lp.point_index)) AS geom
        FROM line_points AS lp
    ),
    -- Find the road of each segment, with its middle point
    -- which avoids the ambiguity of the points located on the intersection nodes
    segment_roads AS (
        SELECT
            sg.part, sg.segment_index, sg.geom, r.road_code
        FROM segments AS sg
        CROSS JOIN LATERAL (
            SELECT e.road_code
            FROM road_graph.edges AS e
            WHERE ST_DWithin(e.geom, ST_LineInterpolatePoint(sg.geom, 0.5), _tolerance)
            ORDER BY ST_Distance(e.geom, ST_LineInterpolatePoint(sg.geom, 0.5)), e.road_code
            LIMIT 1
        ) AS r
        WHERE sg.geom IS NOT NULL
        AND ST_Length(sg.geom) > 0
    ),
    -- Group the consecutive segments on the same road
    groups AS (
        SELECT
            sr.*,
            sr.segment_index - row_number() OVER (PARTITION BY sr.part, sr.road_code ORDER BY sr.segment_index) AS group_id
        FROM segment_roads AS sr
    ),
    road_lines AS (
        SELECT
            row_number() OVER (ORDER BY min(g.segment_index))::integer AS road_order,
            g.road_code,
            ST_LineMerge(ST_MakeLine(g.geom ORDER BY g.segment_index)) AS geom
        FROM groups AS g
        GROUP BY g.part, g.road_code, g.group_id
    ),
    road_references AS (
        SELECT
            rl.*,
            -- For roundabouts, the start and end points of the closed road are the same:
            -- use points 1cm inside the line to avoid any ambiguity
            -- and correct the references afterwards with this shift
            CASE
                WHEN ro.road_type = 'roundabout' AND ST_Length(rl.geom) > 0.1 THEN 0.01
                ELSE 0
            END AS shift,
            road_graph.get_reference_from_point(
                CASE
                    WHEN ro.road_type = 'roundabout' AND ST_Length(rl.geom) > 0.1
                        THEN ST_LineInterpolatePoint(rl.geom, 0.01 / ST_Length(rl.geom))
                    ELSE ST_StartPoint(rl.geom)
                END,
                rl.road_code,
                False
            ) AS start_ref,
            road_graph.get_reference_from_point(
                CASE
                    WHEN ro.road_type = 'roundabout' AND ST_Length(rl.geom) > 0.1
                        THEN ST_LineInterpolatePoint(rl.geom, 1 - 0.01 / ST_Length(rl.geom))
                    ELSE ST_EndPoint(rl.geom)
                END,
                rl.road_code,
                False
            ) AS end_ref
        FROM road_lines AS rl
        LEFT JOIN road_graph.roads AS ro
            ON ro.road_code = rl.road_code
    ),
    road_directions AS (
        SELECT
            rr.*,
            CASE
                WHEN (rr.end_ref->>'cumulative')::numeric >= (rr.start_ref->>'cumulative')::numeric THEN 1
                ELSE -1
            END AS sign
        FROM road_references AS rr
    )
    SELECT
        rd.road_order,
        rd.road_code,
        (rd.start_ref->>'marker_code')::integer,
        ((rd.start_ref->>'abscissa')::numeric - rd.sign * rd.shift)::real,
        ((rd.start_ref->>'cumulative')::numeric - rd.sign * rd.shift)::real,
        (rd.end_ref->>'marker_code')::integer,
        ((rd.end_ref->>'abscissa')::numeric + rd.sign * rd.shift)::real,
        ((rd.end_ref->>'cumulative')::numeric + rd.sign * rd.shift)::real,
        CASE WHEN rd.sign = 1 THEN 'downstream' ELSE 'upstream' END,
        round(ST_Length(rd.geom)::numeric, 2)::real,
        rd.geom::geometry(LineString, 2154)
    FROM road_directions AS rd
    ORDER BY rd.road_order
    ;
END;
$$;


-- FUNCTION get_road_sections_from_snapped_line(_line geometry, _tolerance real)
COMMENT ON FUNCTION road_graph.get_road_sections_from_snapped_line(_line geometry, _tolerance real) IS 'Return the ordered list of the roads followed by the given line, with the start and end references (marker, abscissa and cumulative) for each road, the direction (downstream or upstream) and the line portion on this road.
The line must follow the road graph edges, for example the result of the function get_snapped_line_from_track. The parameter _tolerance (default 1m) is the maximum distance between the line and the edges.
A line without SRID is considered to be in the road graph projection, and other lines are reprojected.
Example of output (the geom column is not shown):
 road_order | road_code     | start_marker | start_abscissa | start_cumulative | end_marker | end_abscissa | end_cumulative | direction  | length
------------+---------------+--------------+----------------+------------------+------------+--------------+----------------+------------+--------
          1 | D40           |           14 |         905.27 |          16361.8 |         15 |       396.15 |        16761.4 | downstream |  399.6
          2 | GIR_D40_D16-1 |            0 |              0 |                0 |          0 |        39.17 |          39.17 | downstream |  39.17
          3 | D16           |            0 |         716.82 |           716.82 |          0 |         1.62 |           1.62 | upstream   | 715.19
';


-- get_road_start_edge(text, integer[])
CREATE FUNCTION road_graph.get_road_start_edge(_road_code text, _edge_ids integer[]) RETURNS integer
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


-- FUNCTION get_road_start_edge(_road_code text, _edge_ids integer[])
COMMENT ON FUNCTION road_graph.get_road_start_edge(_road_code text, _edge_ids integer[]) IS 'Find, among the given edges of the road, the edge starting at the first marker of the road (less than 50 cm away).

It is used to choose where a closed ring starts: this edge has no previous edge.

It returns the id of the edge, or NULL if none of the given edges starts at the first marker.
';


-- get_road_substring_from_references(text, integer, real, integer, real, real, text, boolean, boolean)
CREATE FUNCTION road_graph.get_road_substring_from_references(_road_code text, _start_marker_code integer, _start_marker_abscissa real, _end_marker_code integer, _end_marker_abscissa real, _offset real, _side text, _from_first_edge_start boolean DEFAULT false, _to_last_edge_end boolean DEFAULT false) RETURNS jsonb
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
DECLARE
    _road_edges_min_max_values record;
    _roundabout_data record;
    _start_multilinestring record;
    _end_multilinestring record;
    _start_closest_marker_abscissa real;
    _end_closest_marker_abscissa real;
    _start_downstream_road geometry(MULTILINESTRING, 2154);
    _start_downstream_road_m geometry(MULTILINESTRINGM, 2154);
    _end_downstream_road geometry(MULTILINESTRING, 2154);
    _end_downstream_road_m geometry(MULTILINESTRINGM, 2154);
    _start_substring geometry(MULTILINESTRING, 2154);
    _end_substring geometry(MULTILINESTRING, 2154);
    result_multilinestring_a geometry(MULTILINESTRING, 2154);
    result_multilinestring_b geometry(MULTILINESTRING, 2154);
    result_multilinestring geometry(MULTILINESTRING, 2154);
    raise_notice text;
BEGIN

    -- Notice
    raise_notice = coalesce(current_setting('road.graph.raise.notice', true), 'no');

    IF _road_code IS NULL OR trim(_road_code) = '' THEN
        RAISE EXCEPTION 'The road code must be given. It is NULL or empty';
    END IF;

    -- Automatically change start marker code and end marker from the road
    -- depending on the given values
    -- Get min and max marker codes for the road
    SELECT INTO _road_edges_min_max_values
        min(start_marker) AS min_code, max(end_marker) AS max_code,
        min(start_cumulative) AS min_cumulative,
        max(end_cumulative) AS max_cumulative,
        min(start_abscissa) AS min_abscissa,
        max(end_abscissa) AS max_abscissa
    FROM road_graph.edges
    WHERE road_code = _road_code
    ;
    IF _start_marker_code < _road_edges_min_max_values.min_code THEN
        _start_marker_code = _road_edges_min_max_values.min_code;
        -- Use 0 to be at the beginning of the road
        _start_marker_abscissa = _road_edges_min_max_values.min_abscissa;
    END IF;
    IF _end_marker_code > _road_edges_min_max_values.max_code THEN
        _end_marker_code = _road_edges_min_max_values.max_code;
        -- Add 2000m to the end abscissa to go to the end of the line
        _end_marker_abscissa = _road_edges_min_max_values.max_abscissa;
    END IF;
    IF _end_marker_code = _road_edges_min_max_values.max_code
        AND _end_marker_abscissa > _road_edges_min_max_values.max_abscissa THEN
        _end_marker_abscissa = _road_edges_min_max_values.max_abscissa;
    END IF;

    -- For roundabouts, fix issues preventing from calculating the geometry
    -- Useful when processing external data before integrating them into the managed objects
    IF (
        SELECT (r.road_type = 'roundabout') AS test
        FROM road_graph.roads AS r
        WHERE r.road_code = _road_code
    ) IS TRUE THEN
        -- We set the start and end marker code to 0 (the only marker code for roundabouts)
        _start_marker_code = 0;
        _end_marker_code = 0;
        -- If the start point has an abscissa of 0+1M or less than 1 meter, we set it to 0
        IF _start_marker_abscissa <= 1.0 THEN
            _start_marker_abscissa = 0.0;
        END IF;
        -- If the start point has an abscissa less than 1 meter from the max cumulative, we set it to 0
        IF abs(_road_edges_min_max_values.max_abscissa - _start_marker_abscissa) <= 1.0 THEN
            _start_marker_abscissa = 0.0;
        END IF;
        -- If the end point has an abscissa lower than 1 meter, we set it to the max cumulative
        IF _end_marker_abscissa <= 1.0 THEN
            _end_marker_abscissa = _road_edges_min_max_values.max_abscissa;
        END IF;
        -- If the end point has an abscissa close to the max cumulative, we set it to the max cumulative
        IF abs(_road_edges_min_max_values.max_abscissa - _end_marker_abscissa) <= 1 THEN
            _end_marker_abscissa = _road_edges_min_max_values.max_abscissa;
        END IF;
    END IF;

    -- Tests
    IF _start_marker_code > _end_marker_code THEN
        RAISE EXCEPTION 'The start marker code (%) cannot be greater than the end marker code (%)',
            _start_marker_code, _end_marker_code
        ;
    END IF;
    IF _start_marker_code = _end_marker_code
        AND _start_marker_abscissa >= _end_marker_abscissa
    THEN
        RAISE EXCEPTION 'The start abscissa (%) cannot be equal or greater than the end abscissa (%) when the start and end marker have the same code (%)',
            _start_marker_abscissa, _end_marker_abscissa, _start_marker_code
        ;
    END IF;

    -- Add default values for offset and side if they are NULL
    _offset = Coalesce(_offset, 0.0);
    _side = Coalesce(_side, 'right');


    -- Then we may add the first edge (touching the start point)
    IF _from_first_edge_start IS TRUE THEN
        -- We get the edges closest to the given start marker
        -- (its start point is before the marker)
        SELECT e.start_marker, e.start_abscissa
        INTO _start_marker_code, _start_marker_abscissa
        FROM road_graph.edges AS e
        WHERE e.road_code = _road_code
        AND e.start_marker::int * 10000 + e.start_abscissa <= _start_marker_code * 10000 + _start_marker_abscissa
        ORDER BY e.start_cumulative DESC
        LIMIT 1
        ;
    END IF;
    -- Then we may add the last edge (touching the end point)
    IF _to_last_edge_end IS TRUE THEN
        -- We get the edges closest to the given end marker
        -- (its end is after the marker)
        SELECT e.end_marker, e.end_abscissa
        INTO _end_marker_code, _end_marker_abscissa
        FROM road_graph.edges AS e
        WHERE e.road_code = _road_code
        AND e.end_marker * 10000 + e.end_abscissa >= _end_marker_code * 10000 + _end_marker_abscissa
        ORDER BY e.end_cumulative ASC
        LIMIT 1
        ;
    END IF;

    -- Get downstream start MULTILINESTRING from start marker to end of the road
    SELECT
        closest_marker_abscissa,
        downstream_road
    FROM
        jsonb_to_record(
            road_graph.get_downstream_multilinestring_from_reference(
                _road_code, _start_marker_code, _start_marker_abscissa
            )
        ) AS (
            road_code text, marker_code integer, abscissa real,
            closest_marker_abscissa real,
            downstream_road geometry(MULTILINESTRING, 2154)
        )
    INTO _start_multilinestring
    ;
    IF raise_notice = 'yes'  THEN
        RAISE NOTICE '_start_multilinestring  closest_marker_abscissa %', _start_multilinestring.closest_marker_abscissa;
        RAISE NOTICE '_start_multilinestring  downstream_road %', ST_AsText(_start_multilinestring.downstream_road);
    END IF;

    _start_closest_marker_abscissa = _start_multilinestring.closest_marker_abscissa;
    _start_downstream_road = _start_multilinestring.downstream_road;
    -- Add measure to the downstream road part from 0 to length
    _start_downstream_road_m = ST_AddMeasure(_start_downstream_road, 0, ST_Length(_start_downstream_road));

    IF raise_notice = 'yes'  THEN
        RAISE NOTICE '_start_downstream_road_m %', ST_AsText(_start_downstream_road_m);
    END IF;
    -- Get downstream end MULTILINESTRING from end marker to end of the road
    SELECT
        closest_marker_abscissa,
        downstream_road
    FROM
        jsonb_to_record(
            road_graph.get_downstream_multilinestring_from_reference(
                _road_code, _end_marker_code, _end_marker_abscissa
            )
        ) AS (
            road_code text, marker_code integer, abscissa real,
            closest_marker_abscissa real,
            downstream_road geometry(MULTILINESTRING, 2154)
        )
    INTO _end_multilinestring
    ;
    IF raise_notice = 'yes'  THEN
        RAISE NOTICE '_end_multilinestring closest_marker_abscissa %', _end_multilinestring.closest_marker_abscissa;
        RAISE NOTICE '_end_multilinestring downstream_road %', ST_AsText(_end_multilinestring.downstream_road);
    END IF;

    _end_closest_marker_abscissa = _end_multilinestring.closest_marker_abscissa;
    _end_downstream_road = _end_multilinestring.downstream_road;
    -- Add measure to the downstream road part from 0 to length
    _end_downstream_road_m = ST_AddMeasure(_end_downstream_road, 0, ST_Length(_end_downstream_road));

    IF raise_notice = 'yes'  THEN
        RAISE NOTICE '_end_downstream_road_m %', ST_AsText(_end_downstream_road_m);
    END IF;
    -- Create substring lines
    -- start
    _start_substring = ST_CollectionExtract(
        ST_Force2D(ST_LocateBetween(
            _start_downstream_road_m,
            CASE
                WHEN _start_marker_abscissa - _start_closest_marker_abscissa >= ST_Length(_start_downstream_road)
                    THEN ST_Length(_start_downstream_road)
                ELSE _start_marker_abscissa - _start_closest_marker_abscissa
            END,
            ST_Length(_start_downstream_road)
        ))
        , 2
    )
    ;
    IF raise_notice = 'yes' THEN
        RAISE NOTICE '_start_substring  %', ST_AsText(_start_substring);
    END IF;

    -- end
    _end_substring = ST_CollectionExtract(
        ST_Force2D(ST_LocateBetween(
            _end_downstream_road_m,
            CASE
                WHEN _end_marker_abscissa - _end_closest_marker_abscissa >= ST_Length(_end_downstream_road)
                    THEN ST_Length(_end_downstream_road)
                ELSE _end_marker_abscissa - _end_closest_marker_abscissa
            END,
            ST_Length(_end_downstream_road)
        ))
        , 2
    )
    ;
    IF raise_notice = 'yes' THEN
        RAISE NOTICE '_end_substring  %', ST_AsText(_end_substring);
    END IF;

    -- Return multilinestring between given references
    -- First we do the difference between start and end substrings to remove the common part between them
    result_multilinestring :=
        ST_Difference(
            -- start
            _start_substring,
            --end
            _end_substring,
            -- we must use a tolerance to be sure the 2 lines are considered as equal
            -- when they are very close but not exactly equal due to digitizing or calculation precision issues
            0.01
        )
    ;
    IF raise_notice = 'yes' THEN
        RAISE NOTICE 'result_multilinestring ST_Difference  %', ST_AsText(result_multilinestring);
    END IF;


    -- Then we must merge the touching lines to avoid the offset curve function to produce gaps or crossing lines
    result_multilinestring_a = ST_LineMerge(
        result_multilinestring
        -- , True
    );
    IF raise_notice = 'yes' THEN
        RAISE NOTICE 'result_multilinestring ST_LineMerge  %', ST_AsText(result_multilinestring);
    END IF;

    -- Then we apply the offset curve on the result
    -- BEWARE: The ST_OffsetCurve does not respect the initial linestring node order !
    -- The function road_graph.reorder_multilinestring_parts will do the job
    result_multilinestring_b :=
    ST_Multi(
        ST_LineMerge(
            ST_OffsetCurve(
                ST_Multi(
                    result_multilinestring_a
                )::geometry(MULTILINESTRING, 2154),
                -- The offset value is multiplied by +1 or -1 depending on the side (right or left)
                ((json_build_object('left', +1, 'right', -1))->>("_side"))::integer * "_offset"
            )
            -- ,
            -- True
        )
    )
    ;

    -- Reorder the multilinestring parts if needed
    -- This method also ensure that the lines are orientations follows the references
    result_multilinestring_b := road_graph.reorder_multilinestring_parts(
        result_multilinestring_b,
        _road_code
    );

    -- Raise notice with the final result
    -- We reduce the precision, but not too much
    result_multilinestring = ST_ReducePrecision(
        result_multilinestring_b,
        0.01
    );
    IF raise_notice = 'yes'  THEN
        RAISE NOTICE 'result_multilinestring  %', ST_AsText(result_multilinestring);
    END IF;

    -- Return full JSONb with parameters and computed geometry
    RETURN jsonb_build_object(
        'road_code', _road_code,
        'start_marker_code', _start_marker_code,
        'start_marker_abscissa', _start_marker_abscissa,
        'end_marker_code', _end_marker_code,
        'end_marker_abscissa', _end_marker_abscissa,
        'offset', _offset,
        'side', _side,
        'start_geom', _start_substring,
        'end_geom', _end_substring,
        'geom', result_multilinestring
    );

END;
$$;


-- FUNCTION get_road_substring_from_references(_road_code text, _start_marker_code integer, _start_marker_abscissa real, _end_marker_code integer, _end_marker_abscissa real, _offset real, _side text, _from_first_edge_start boolean, _to_last_edge_end boolean)
COMMENT ON FUNCTION road_graph.get_road_substring_from_references(_road_code text, _start_marker_code integer, _start_marker_abscissa real, _end_marker_code integer, _end_marker_abscissa real, _offset real, _side text, _from_first_edge_start boolean, _to_last_edge_end boolean) IS 'Returns a JSON object with the given references and the geometry of the built linestring. The produced multilinestring geometry has been reordered based on the graph if it contains more than one part.
The parameters _from_first_edge_start & _to_last_edge_end allows to respectively add the edge under the result linestring start point & the edge under the result linestring end point.';


-- get_roundabout_crossings(text[])
CREATE FUNCTION road_graph.get_roundabout_crossings(_roundabout_codes text[] DEFAULT NULL::text[]) RETURNS TABLE(roundabout_code text, road_code text, entry_edge_id integer, exit_edge_id integer, entry_cumulative real)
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


-- get_snapped_line_from_track(geometry, real, real, real)
CREATE FUNCTION road_graph.get_snapped_line_from_track(_track geometry, _densify_distance real DEFAULT 2, _max_distance real DEFAULT 25, _road_change_penalty real DEFAULT 100) RETURNS geometry
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
DECLARE
    track geometry;
    points geometry[];
    point_record record;
    raise_notice text;
    -- Choice of the road for each point
    previous_roads text[];
    previous_costs double precision[];
    current_costs double precision[];
    candidate_cost double precision;
    best_cost double precision;
    best_previous_road text;
    current_road text;
    point_ids integer[] := '{}';
    point_offsets integer[] := '{}';
    flat_roads text[] := '{}';
    flat_previous_roads text[] := '{}';
    chosen_roads text[];
    block_end integer;
    -- Runs of consecutive points snapped on the same edge
    s integer := 0;
    run_edges integer[] := '{}';
    run_start_nodes integer[] := '{}';
    run_end_nodes integer[] := '{}';
    run_lengths double precision[] := '{}';
    run_first_m double precision[] := '{}';
    run_last_m double precision[] := '{}';
    run_min_m double precision[] := '{}';
    run_max_m double precision[] := '{}';
    node_in integer;
    node_out integer;
    node_m double precision;
    -- Final list of edges, with the edges added to fill the gaps
    f integer := 0;
    final_edges integer[] := '{}';
    final_start_nodes integer[] := '{}';
    final_end_nodes integer[] := '{}';
    final_first_m double precision[] := '{}';
    final_last_m double precision[] := '{}';
    bridge record;
    bridge_edge record;
    -- Geometry building
    edge_geom geometry;
    entry_m double precision;
    exit_m double precision;
    pieces geometry[] := '{}';
    parts geometry[] := '{}';
    i integer;
    j integer;
    k integer;
    p integer;
BEGIN
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');

    IF _track IS NULL OR ST_IsEmpty(_track) THEN
        RETURN NULL;
    END IF;

    -- Use the road graph projection
    -- A geometry without SRID is considered to be in the road graph projection
    track = ST_Force2D(_track);
    IF ST_SRID(track) = 0 THEN
        track = ST_SetSRID(track, 2154);
    ELSIF ST_SRID(track) != 2154 THEN
        track = ST_Transform(track, 2154);
    END IF;

    -- Build a single linestring from the track (a GPX track can contain multiple segments)
    track = ST_LineMerge(track);
    IF GeometryType(track) != 'LINESTRING' THEN
        track = ST_MakeLine(ARRAY(
            SELECT d.geom
            FROM ST_Dump(track) AS d
            ORDER BY d.path
        ));
    END IF;

    -- Densify the track and get its points
    points = ARRAY(
        SELECT d.geom
        FROM ST_DumpPoints(ST_Segmentize(track, _densify_distance)) AS d
        ORDER BY d.path
    );
    IF raise_notice IN ('info', 'debug') THEN
        RAISE NOTICE 'get_snapped_line_from_track - % points', array_length(points, 1);
    END IF;

    -- 1/ Choose the road for each point
    -- We do not simply take the closest road, which would lead to zigzags
    -- between two roads when the track is not precise.
    -- We search the sequence of roads which minimizes the sum of:
    -- * the distances between the points and their roads,
    --   multiplied by the densify distance (~ the surface between the track and the roads)
    -- * a penalty each time the road changes between two consecutive points (Viterbi algorithm)
    -- Points further than _max_distance from any road are ignored
    FOR point_record IN
        SELECT
            c.idx,
            array_agg(c.road_code ORDER BY c.road_code) AS roads,
            array_agg(c.distance ORDER BY c.road_code) AS distances
        FROM (
            SELECT pt.idx, e.road_code, min(ST_Distance(e.geom, points[pt.idx])) AS distance
            FROM generate_subscripts(points, 1) AS pt(idx)
            INNER JOIN road_graph.edges AS e
                ON ST_DWithin(e.geom, points[pt.idx], _max_distance)
            GROUP BY pt.idx, e.road_code
        ) AS c
        GROUP BY c.idx
        ORDER BY c.idx
    LOOP
        current_costs = '{}';
        FOR j IN 1..array_length(point_record.roads, 1) LOOP
            best_cost = NULL;
            best_previous_road = NULL;
            FOR k IN 1..coalesce(array_length(previous_roads, 1), 0) LOOP
                candidate_cost = previous_costs[k]
                    + CASE WHEN previous_roads[k] = point_record.roads[j] THEN 0 ELSE _road_change_penalty END
                ;
                -- In case of equality, keep the same road
                IF best_cost IS NULL OR candidate_cost < best_cost
                    OR (candidate_cost = best_cost AND previous_roads[k] = point_record.roads[j])
                THEN
                    best_cost = candidate_cost;
                    best_previous_road = previous_roads[k];
                END IF;
            END LOOP;
            current_costs = current_costs || (coalesce(best_cost, 0) + point_record.distances[j] * _densify_distance);
            flat_roads = flat_roads || point_record.roads[j];
            flat_previous_roads = flat_previous_roads || best_previous_road;
        END LOOP;
        point_ids = point_ids || point_record.idx;
        point_offsets = point_offsets || (array_length(flat_roads, 1) - array_length(point_record.roads, 1) + 1);
        previous_roads = point_record.roads;
        previous_costs = current_costs;
    END LOOP;

    IF array_length(point_ids, 1) IS NULL THEN
        IF raise_notice IN ('info', 'debug') THEN
            RAISE NOTICE 'get_snapped_line_from_track - no road found closer than % m', _max_distance;
        END IF;
        RETURN NULL;
    END IF;

    -- Get back the best sequence of roads, from the last point to the first one
    best_cost = NULL;
    FOR k IN 1..array_length(previous_roads, 1) LOOP
        IF best_cost IS NULL OR previous_costs[k] < best_cost THEN
            best_cost = previous_costs[k];
            current_road = previous_roads[k];
        END IF;
    END LOOP;
    chosen_roads = array_fill(NULL::text, ARRAY[array_length(point_ids, 1)]);
    FOR i IN REVERSE array_length(point_ids, 1)..1 LOOP
        chosen_roads[i] = current_road;
        block_end = CASE
            WHEN i < array_length(point_ids, 1) THEN point_offsets[i + 1] - 1
            ELSE array_length(flat_roads, 1)
        END;
        FOR p IN point_offsets[i]..block_end LOOP
            IF flat_roads[p] = current_road THEN
                current_road = flat_previous_roads[p];
                EXIT;
            END IF;
        END LOOP;
    END LOOP;

    -- 2/ Snap each point on the closest edge of its road
    -- and group consecutive points snapped on the same edge.
    -- When the road changes, the points located just before or after the intersection
    -- can be snapped beyond the intersection node, which creates a spur:
    -- an edge entered and left by the same node.
    -- We remove these spurs if they are shorter than _max_distance.
    FOR point_record IN
        SELECT
            c.ord,
            e.id, e.start_node, e.end_node,
            ST_Length(e.geom) AS edge_length,
            ST_LineLocatePoint(e.geom, points[c.idx]) AS measure
        FROM unnest(point_ids, chosen_roads) WITH ORDINALITY AS c(idx, road_code, ord)
        CROSS JOIN LATERAL (
            SELECT ee.id, ee.start_node, ee.end_node, ee.geom
            FROM road_graph.edges AS ee
            WHERE ee.road_code = c.road_code
            AND ST_DWithin(ee.geom, points[c.idx], _max_distance)
            ORDER BY ST_Distance(ee.geom, points[c.idx]), ee.id
            LIMIT 1
        ) AS e
        ORDER BY c.ord
    LOOP
        LOOP
            -- Same edge as the previous run: merge
            IF s > 0 AND run_edges[s] = point_record.id THEN
                run_last_m[s] = point_record.measure;
                run_min_m[s] = least(run_min_m[s], point_record.measure);
                run_max_m[s] = greatest(run_max_m[s], point_record.measure);
                EXIT;
            END IF;

            -- Remove the previous run if it is a spur
            IF s > 1 AND run_start_nodes[s] != run_end_nodes[s] THEN
                node_in = CASE
                    WHEN run_end_nodes[s - 1] IN (run_start_nodes[s], run_end_nodes[s]) THEN run_end_nodes[s - 1]
                    WHEN run_start_nodes[s - 1] IN (run_start_nodes[s], run_end_nodes[s]) THEN run_start_nodes[s - 1]
                END;
                node_out = CASE
                    WHEN point_record.start_node IN (run_start_nodes[s], run_end_nodes[s]) THEN point_record.start_node
                    WHEN point_record.end_node IN (run_start_nodes[s], run_end_nodes[s]) THEN point_record.end_node
                END;
                IF node_in = node_out THEN
                    node_m = CASE WHEN node_in = run_start_nodes[s] THEN 0 ELSE 1 END;
                    IF greatest(abs(run_min_m[s] - node_m), abs(run_max_m[s] - node_m)) * run_lengths[s] <= _max_distance THEN
                        s = s - 1;
                        -- Test again with the new previous run
                        CONTINUE;
                    END IF;
                END IF;
            END IF;

            -- New run
            s = s + 1;
            run_edges[s] = point_record.id;
            run_start_nodes[s] = point_record.start_node;
            run_end_nodes[s] = point_record.end_node;
            run_lengths[s] = point_record.edge_length;
            run_first_m[s] = point_record.measure;
            run_last_m[s] = point_record.measure;
            run_min_m[s] = point_record.measure;
            run_max_m[s] = point_record.measure;
            EXIT;
        END LOOP;
    END LOOP;

    -- 3/ Fill the gaps between two consecutive edges which are not connected,
    -- for example when a short road (roundabout) has been skipped.
    -- We search the shortest path of maximum 5 edges between the two edges
    FOR i IN 1..s LOOP
        f = f + 1;
        final_edges[f] = run_edges[i];
        final_start_nodes[f] = run_start_nodes[i];
        final_end_nodes[f] = run_end_nodes[i];
        final_first_m[f] = run_first_m[i];
        final_last_m[f] = run_last_m[i];

        CONTINUE WHEN i = s;
        CONTINUE WHEN run_start_nodes[i] IN (run_start_nodes[i + 1], run_end_nodes[i + 1])
            OR run_end_nodes[i] IN (run_start_nodes[i + 1], run_end_nodes[i + 1])
        ;

        WITH RECURSIVE
        edge_a AS (
            SELECT e.*, ST_LineInterpolatePoint(e.geom, run_last_m[i]) AS point
            FROM road_graph.edges AS e
            WHERE e.id = run_edges[i]
        ),
        edge_b AS (
            SELECT e.*, ST_LineInterpolatePoint(e.geom, run_first_m[i + 1]) AS point
            FROM road_graph.edges AS e
            WHERE e.id = run_edges[i + 1]
        ),
        local_edges AS (
            SELECT e.id, e.start_node, e.end_node, ST_Length(e.geom) AS edge_length
            FROM road_graph.edges AS e, edge_a AS a, edge_b AS b
            WHERE ST_DWithin(e.geom, ST_MakeLine(a.point, b.point), 2 * _max_distance)
            AND e.id NOT IN (a.id, b.id)
        ),
        start_nodes AS (
            SELECT a.start_node AS node, run_last_m[i] * ST_Length(a.geom) AS cost FROM edge_a AS a
            UNION ALL
            SELECT a.end_node, (1 - run_last_m[i]) * ST_Length(a.geom) FROM edge_a AS a
        ),
        end_nodes AS (
            SELECT b.start_node AS node, run_first_m[i + 1] * ST_Length(b.geom) AS cost FROM edge_b AS b
            UNION ALL
            SELECT b.end_node, (1 - run_first_m[i + 1]) * ST_Length(b.geom) FROM edge_b AS b
        ),
        paths AS (
            SELECT
                sn.node, ARRAY[]::integer[] AS edges, ARRAY[sn.node] AS nodes,
                sn.cost, 0 AS depth
            FROM start_nodes AS sn
            UNION ALL
            SELECT
                CASE WHEN l.start_node = pa.node THEN l.end_node ELSE l.start_node END,
                pa.edges || l.id,
                pa.nodes || CASE WHEN l.start_node = pa.node THEN l.end_node ELSE l.start_node END,
                pa.cost + l.edge_length,
                pa.depth + 1
            FROM paths AS pa
            INNER JOIN local_edges AS l
                ON pa.node IN (l.start_node, l.end_node)
            WHERE pa.depth < 5
            AND NOT l.id = ANY(pa.edges)
        )
        SELECT INTO bridge
            pa.edges, pa.nodes
        FROM paths AS pa
        INNER JOIN end_nodes AS en
            ON en.node = pa.node
        WHERE pa.depth > 0
        ORDER BY pa.cost + en.cost, pa.depth
        LIMIT 1
        ;
        CONTINUE WHEN bridge.edges IS NULL;

        IF raise_notice = 'debug' THEN
            RAISE NOTICE 'get_snapped_line_from_track - gap between edges % and % filled with edges %',
                run_edges[i], run_edges[i + 1], bridge.edges
            ;
        END IF;
        FOR j IN 1..array_length(bridge.edges, 1) LOOP
            SELECT INTO bridge_edge e.id, e.start_node, e.end_node
            FROM road_graph.edges AS e
            WHERE e.id = bridge.edges[j]
            ;
            f = f + 1;
            final_edges[f] = bridge_edge.id;
            final_start_nodes[f] = bridge_edge.start_node;
            final_end_nodes[f] = bridge_edge.end_node;
            final_first_m[f] = CASE
                WHEN bridge_edge.start_node = bridge_edge.end_node THEN 0
                WHEN bridge.nodes[j] = bridge_edge.start_node THEN 0
                ELSE 1
            END;
            final_last_m[f] = 1 - final_first_m[f];
        END LOOP;
    END LOOP;

    -- 4/ Build the line from the edges geometries
    -- Each edge is used from the node connecting it to the previous edge
    -- (or from the first snapped point) to the node connecting it to the next edge
    -- (or to the last snapped point).
    -- If two consecutive edges are not connected, a new part is created.
    FOR i IN 1..f LOOP
        node_in = NULL;
        node_out = NULL;
        IF i > 1 THEN
            node_in = CASE
                WHEN final_start_nodes[i] IN (final_start_nodes[i - 1], final_end_nodes[i - 1]) THEN final_start_nodes[i]
                WHEN final_end_nodes[i] IN (final_start_nodes[i - 1], final_end_nodes[i - 1]) THEN final_end_nodes[i]
            END;
        END IF;
        IF i < f THEN
            node_out = CASE
                WHEN final_end_nodes[i] IN (final_start_nodes[i + 1], final_end_nodes[i + 1]) THEN final_end_nodes[i]
                WHEN final_start_nodes[i] IN (final_start_nodes[i + 1], final_end_nodes[i + 1]) THEN final_start_nodes[i]
            END;
        END IF;

        -- A closed edge (roundabout) is entered by its start and left by its end
        entry_m = CASE
            WHEN node_in IS NULL THEN final_first_m[i]
            WHEN final_start_nodes[i] = final_end_nodes[i] THEN 0
            WHEN node_in = final_start_nodes[i] THEN 0
            ELSE 1
        END;
        exit_m = CASE
            WHEN node_out IS NULL THEN final_last_m[i]
            WHEN final_start_nodes[i] = final_end_nodes[i] THEN 1
            WHEN node_out = final_start_nodes[i] THEN 0
            ELSE 1
        END;

        -- New part if the edge is not connected to the previous one
        IF i > 1 AND node_in IS NULL AND array_length(pieces, 1) > 0 THEN
            parts = parts || ST_MakeLine(pieces);
            pieces = '{}';
        END IF;

        CONTINUE WHEN entry_m = exit_m;
        SELECT INTO edge_geom e.geom
        FROM road_graph.edges AS e
        WHERE e.id = final_edges[i]
        ;
        pieces = pieces || CASE
            WHEN entry_m < exit_m THEN ST_LineSubstring(edge_geom, entry_m, exit_m)
            ELSE ST_Reverse(ST_LineSubstring(edge_geom, exit_m, entry_m))
        END;
    END LOOP;
    IF array_length(pieces, 1) > 0 THEN
        parts = parts || ST_MakeLine(pieces);
    END IF;

    IF array_length(parts, 1) IS NULL THEN
        RETURN NULL;
    END IF;

    RETURN ST_Multi(ST_RemoveRepeatedPoints(ST_Collect(parts), 0.001));
END;
$$;


-- FUNCTION get_snapped_line_from_track(_track geometry, _densify_distance real, _max_distance real, _road_change_penalty real)
COMMENT ON FUNCTION road_graph.get_snapped_line_from_track(_track geometry, _densify_distance real, _max_distance real, _road_change_penalty real) IS 'Build a multilinestring snapped on the road graph edges from a GPS track (for example from a GPX file) which can be imprecise.
The track is densified with a point every _densify_distance meters (default 2m), and each point is assigned to one of the roads closer than _max_distance (default 25m).
To avoid zigzags between two close roads, the chosen sequence of roads minimizes the sum of the distances between the points and their roads, plus a penalty _road_change_penalty (default 100, expressed as a surface in m² between the track and the roads) each time the road changes.
The returned geometry follows the edges geometries, in the direction of the track. Gaps between two unconnected edges are filled with the shortest path of maximum 5 edges. If no path is found, a new part is created in the multilinestring.
A track without SRID is considered to be in the road graph projection, and other tracks are reprojected. The result is returned in the road graph projection.
The result can be passed to the function get_road_sections_from_snapped_line to get the references of the crossed roads.';



-- get_spatial_road(text)
CREATE FUNCTION road_graph.get_spatial_road(_road_code text) RETURNS geometry
    LANGUAGE plpgsql
    SET search_path TO 'public'
    AS $$
DECLARE
    road_geom geometry(multilinestringM, 2154);
BEGIN
    -- Get ordered edges for the road, then build the road geometry
    WITH ordered_ids AS (
        SELECT *
        FROM road_graph.get_ordered_edges(_road_code, -1, 'downstream')
    ),
    build_geom AS (
        SELECT
            ST_Collect(e.geom ORDER BY o.edge_order, e.start_cumulative) AS geom
        FROM road_graph.edges AS e
        INNER JOIN ordered_ids AS o
            ON e.id = o.id
        WHERE e.road_code = o.road_code
    )
    SELECT INTO road_geom
        ST_AddMeasure(ST_Multi(r.geom), 0, ST_Length(r.geom)) AS geom
    FROM build_geom AS r
    ;

    RETURN road_geom;

END;
$$;


-- FUNCTION get_spatial_road(_road_code text)
COMMENT ON FUNCTION road_graph.get_spatial_road(_road_code text) IS 'Build the road geometry for the given road id. It can then be used with ST_LocateAlong.';


-- get_updated_roads_from_editing_session(integer)
CREATE FUNCTION road_graph.get_updated_roads_from_editing_session(_editing_session_id integer) RETURNS TABLE(road_codes text[])
    LANGUAGE plpgsql
    AS $$
BEGIN
    RETURN QUERY
    WITH
    items AS (
        SELECT unnest(array['edges', 'markers']) AS item
    ),
    ids AS (
        SELECT item, logged_ids->item AS item_ids
        FROM items, "road_graph".editing_sessions
        WHERE status = 'edited'
        AND id = _editing_session_id
    ),
    queries AS (
        SELECT item, "key"::integer AS id, "value" AS op
        FROM ids, jsonb_each_text(item_ids)
    ),
    objects_ids AS (
        SELECT
            item,
            array_agg(id) AS o_ids
        FROM queries
        GROUP BY item
    ),
    codes AS (
        SELECT
            DISTINCT e.road_code
        FROM
            road_graph_editing.edges AS e,
            objects_ids AS o
        WHERE o.item = 'edges' AND e.id = ANY(o.o_ids)
        UNION
        SELECT
            DISTINCT m.road_code
        FROM
            road_graph_editing.markers AS m,
            objects_ids AS o
        WHERE o.item = 'markers' AND m.id = ANY(o.o_ids)
    )
    SELECT
        array_agg(DISTINCT road_code) AS road_codes
    FROM codes
    ;

END;
$$;


-- FUNCTION get_updated_roads_from_editing_session(_editing_session_id integer)
COMMENT ON FUNCTION road_graph.get_updated_roads_from_editing_session(_editing_session_id integer) IS 'Get distinct road_code values from the objects concerned by editing_sessions.logged_ids column content for the given editing session';


-- get_upper_roundabout_node_to_delete(text)
CREATE FUNCTION road_graph.get_upper_roundabout_node_to_delete(_road_code text) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
    check_record record;
BEGIN
    WITH node AS (
        -- Get the node at the higher position in the roundabout
    	SELECT n.id, n.geom, e.id AS edge_id
    	FROM road_graph.nodes AS n
    	JOIN road_graph.edges AS e
    		ON e.road_code = _road_code
    		AND n.id IN (e.start_node, e.end_node)
        -- Do not take into account nodes connected to other roads
        -- since they are not only part of the roundabout but must be kept
        WHERE NOT EXISTS (
            SELECT f.id
            FROM road_graph.edges AS f
            WHERE f.road_code != _road_code
            AND n.id IN (f.start_node, f.end_node)
        )
    	ORDER BY ST_Y(n.geom) DESC LIMIT 1
    ),
    check_node AS (
        -- Intersects a circle of radius 1m around the node
        -- with the related edges so that we can then compare
        -- the generated points Y to the node Y
    	SELECT
    		n.id, e.id AS edge_id,
    		n.geom,
    		ST_Intersection(ST_ExteriorRing(ST_Buffer(n.geom, 1)), e.geom) AS inter
    	FROM node AS n
    	JOIN road_graph.edges AS e
    		ON n.id IN (e.start_node, e.end_node)
    		AND e.road_code = _road_code
    )
    -- Get id
    SELECT INTO check_record
    	n.id,
        bool_and(ST_Y(inter) <= ST_Y(n.geom)) AS ok
    FROM check_node AS n
    GROUP BY n.id
    ;

    IF check_record.ok IS TRUE
    THEN
        RETURN check_record.id;
    ELSE
        RETURN NULL::integer;
    END IF;

END;
$$;


-- FUNCTION get_upper_roundabout_node_to_delete(_road_code text)
COMMENT ON FUNCTION road_graph.get_upper_roundabout_node_to_delete(_road_code text) IS 'Get the roundabout node at the top of the circle. It only exists because QGIS creates a circle with a point at the top.
We need to delete this node and merge edges around it.
This function does nothing if no node is found at the exact top position of the circle.
';


-- import_data_from_template_tables(text, text, text)
CREATE FUNCTION road_graph.import_data_from_template_tables(_source_schema text, _source_edges_table text, _source_markers_table text) RETURNS json
    LANGUAGE plpgsql
    AS $_$
DECLARE
    sql_text text;
    roads_count integer;
    edges_count integer;
    nodes_count integer;
    markers_zero_count integer;
    markers_count integer;
    _set_config text;
    _toggle_triggers boolean;
    _set_val_result integer;
    wrong_road_type record;
    wrong_road_class record;
BEGIN
    -- Default values
    roads_count = 0;
    edges_count = 0;
    nodes_count = 0;
    markers_zero_count = 0;
    markers_count = 0;

    -- Reset edges sequence
    SELECT INTO _set_val_result
    setval(
        pg_get_serial_sequence('road_graph.edges', 'id'),
        (SELECT max(id) FROM road_graph.edges)
    );

    -- Build temporary tables from source tables
    -- Temporary edges
    sql_text = format(
        $SQL$
        CREATE TEMPORARY TABLE temp_edges ON COMMIT DROP AS (
            WITH source AS (
                SELECT
                    -- Stores the original data
                    -- We must use the sequences to keep a link between previous and next edges
                    nextval(pg_get_serial_sequence('road_graph.edges', 'id')) AS id,
                    e.id_source AS id_source,
                    e."edge_order",
                    trim(e."road_code") AS road_code,
                    trim(e."road_class") AS road_class,
                    trim(e."road_type") AS road_type,
                    trim(e."road_class_code") AS road_class_code,
                    e."is_active",
                    trim(e."road_topic") AS road_topic,
                    e."is_access_road",
                    -- Move the geometries nodes to a grid
                    ST_ReducePrecision(ST_geometryN(e.geom, 1), 0.10) AS geom
                FROM %I.%I AS e
            )
            SELECT
                s.*,
                -- get the start point
                ST_StartPoint(s.geom) AS start_point,
                -- get the end point
                ST_EndPoint(s.geom) AS end_point,
                -- previous and next edges
                lag(s.id) OVER(PARTITION BY s.road_code ORDER BY s.edge_order) AS previous_edge_id,
                lead(s.id) OVER(PARTITION BY s.road_code ORDER BY s.edge_order) AS next_edge_id
            FROM source AS s
            WHERE TRUE
            ORDER BY road_code, edge_order
        )
        ;
        $SQL$,
        _source_schema,
        _source_edges_table
    );
    -- RAISE NOTICE 'sql_text = %', sql_text;
    EXECUTE sql_text;

    CREATE INDEX ON temp_edges (road_code);
    CREATE INDEX ON temp_edges USING GIST (start_point);
    CREATE INDEX ON temp_edges USING GIST (end_point);

    -- Check unique values of some fields
    -- road_type
    SELECT INTO wrong_road_type
        count(*) AS nb,
        string_agg(DISTINCT e.road_type, ', ' ORDER BY e.road_type) AS road_types
    FROM temp_edges AS e
    WHERE e.road_type NOT IN ('road', 'roundabout')
    ;
    IF wrong_road_type.nb > 0 THEN
        RETURN json_build_object(
            'status', 'error',
            'message', 'Some values of the field "road_type" are not road or roundabout',
            'data', json_build_object(
                'number', wrong_road_type.nb,
                'details', wrong_road_type.road_types
            ),
            'roads_count', roads_count,
            'edges_count', edges_count,
            'nodes_count', nodes_count,
            'markers_count', markers_zero_count + markers_count
        );
    END IF;

    -- road_class
    SELECT INTO wrong_road_class
        count(*) AS nb,
        string_agg(DISTINCT e.road_class, ', ' ORDER BY e.road_class) AS road_classes
    FROM temp_edges AS e
    WHERE e.road_class NOT IN (
        SELECT "code" FROM road_graph.glossary_road_class
    )
    ;
    IF wrong_road_class.nb > 0 THEN
        RETURN json_build_object(
            'status', 'error',
            'message', 'Some values of the field "road_class" are not present in the table "glossary_road_class"',
            'data', json_build_object(
                'number', wrong_road_class.nb,
                'details', wrong_road_class.road_classes
            ),
            'roads_count', roads_count,
            'edges_count', edges_count,
            'nodes_count', nodes_count,
            'markers_count', markers_zero_count + markers_count
        );
    END IF;

    -- Temporary nodes
    CREATE TEMPORARY TABLE temp_nodes ON COMMIT DROP AS (
        WITH
        union_start_end AS (
            SELECT id AS start_of, NULL AS end_of, start_point AS geom
            FROM temp_edges
            UNION ALL
            SELECT NULL AS start_of, id AS end_of, end_point AS geom
            FROM temp_edges
        ),
        distinct_nodes AS (
            SELECT
                json_agg(DISTINCT start_of) FILTER (WHERE start_of IS NOT NULL) AS start_of,
                json_agg(DISTINCT end_of) FILTER (WHERE end_of IS NOT NULL) AS end_of,
                geom
            FROM union_start_end
            GROUP BY geom
        )
        SELECT *
        FROM distinct_nodes
    )
    ;
    CREATE INDEX ON temp_nodes USING GIST (geom);

    -- Disable topology triggers
    SELECT set_config('road.graph.disable.trigger', '1'::text, true)
        INTO _set_config;
    SELECT road_graph.toggle_foreign_key_constraints(FALSE)
        INTO _toggle_triggers;

    -- Insert nodes
    RAISE NOTICE 'insert nodes';
    INSERT INTO road_graph.nodes AS n
    (created_at, updated_at, geom)
    SELECT
        now()::timestamp(0) without time zone,
        now()::timestamp(0) without time zone,
        geom
    FROM temp_nodes
    ON CONFLICT DO NOTHING
    ;
    GET DIAGNOSTICS nodes_count = ROW_COUNT;

    -- Insert roads
    RAISE NOTICE 'insert roads';
    INSERT INTO road_graph.roads (
        road_code, road_type, road_class,
        road_class_code, is_active, road_topic,
        is_access_road,
        created_at, updated_at
    )
    SELECT DISTINCT
        road_code,
        road_type,
        road_class,
        road_class_code,
        is_active,
        road_topic,
        is_access_road,
        now()::timestamp(0) without time zone,
        now()::timestamp(0) without time zone
    FROM temp_edges
    ON CONFLICT DO NOTHING
    ;
    GET DIAGNOSTICS roads_count = ROW_COUNT;

    -- Insert edges
    RAISE NOTICE 'insert edges';
    INSERT INTO road_graph.edges (
        id, id_source,
        road_code, start_node, end_node,
        previous_edge_id, next_edge_id,
        geom,
        created_at, updated_at
    )
    SELECT
        e.id, e.id_source, e.road_code,
        ns.id, ne.id,
        e.previous_edge_id, e.next_edge_id,
        e.geom,
        now()::timestamp(0) without time zone,
        now()::timestamp(0) without time zone
    FROM temp_edges AS e
    LEFT JOIN road_graph.nodes AS ns
        -- = is faster than ST_Equals
        ON ns.geom = e.start_point
    LEFT JOIN road_graph.nodes AS ne
        ON ne.geom = e.end_point
    ON CONFLICT DO NOTHING
    ;
    GET DIAGNOSTICS edges_count = ROW_COUNT;

    DROP TABLE IF EXISTS temp_nodes;
    DROP TABLE IF EXISTS temp_edges;

    -- Insert markers from source data
    RAISE NOTICE 'insert markers from source';
    sql_text = format(
        $SQL$
        INSERT INTO road_graph.markers (
            id_source,
            road_code, code, abscissa, is_virtual, geom,
            created_at, updated_at
        )
        SELECT
            id_source,
            road_code,
            code,
            abscissa,
            is_virtual,
            ST_ReducePrecision(geom, 0.10) AS geom,
            now()::timestamp(0) without time zone,
            now()::timestamp(0) without time zone
        FROM %I.%I
        -- Only import markers if their road_code is referenced in road_graph.roads
        -- WHERE road_code IN (
        --     SELECT road_code FROM road_graph.roads
        -- )
        ON CONFLICT DO NOTHING
        ;
        $SQL$,
        _source_schema,
        _source_markers_table
    );
    EXECUTE sql_text;
    GET DIAGNOSTICS markers_count = ROW_COUNT;

    -- Insert markers automatic markers at the start of the first edge
    -- Only if there is no other marker nearby (for example with a given abscissa)
    RAISE NOTICE 'insert markers zero';
    WITH zero AS (
        SELECT
            e.road_code,
            0,
            0,
            True,
            ST_StartPoint(e.geom),
            now()::timestamp(0) without time zone,
            now()::timestamp(0) without time zone
        FROM road_graph.edges AS e
        LEFT JOIN road_graph.markers AS m
            ON e.road_code = m.road_code
            AND ST_DWithin(ST_StartPoint(e.geom), m.geom, 1)
        WHERE TRUE
        -- No previous edge : this means it is the start of the road
        AND e.previous_edge_id IS NULL
        -- No corresponding marker within the given distance
        AND m.id IS NULL
    )
    INSERT INTO road_graph.markers (
        road_code, code, abscissa, is_virtual, geom,
        created_at, updated_at
    )
    SELECT *
    FROM zero
    ON CONFLICT DO NOTHING
    ;
    GET DIAGNOSTICS markers_zero_count = ROW_COUNT;

    -- Set the serial values
    RAISE NOTICE 'set serials';
    SELECT INTO _set_val_result
    setval(
        pg_get_serial_sequence('road_graph.edges', 'id'),
        (SELECT max(id) FROM road_graph.edges)
    );
    SELECT INTO _set_val_result
    setval(
        pg_get_serial_sequence('road_graph.nodes', 'id'),
        (SELECT max(id) FROM road_graph.nodes)
    );
    SELECT INTO _set_val_result
    setval(
        pg_get_serial_sequence('road_graph.roads', 'id'),
        (SELECT max(id) FROM road_graph.roads)
    );
    SELECT INTO _set_val_result
    setval(
        pg_get_serial_sequence('road_graph.markers', 'id'),
        (SELECT max(id) FROM road_graph.markers)
    );

    -- Update edges references
    RAISE NOTICE 'update references';
    WITH s AS (
        SELECT e.road_code, array_agg(DISTINCT e.id) AS ids
        FROM road_graph.edges AS e
        WHERE start_marker IS NULL OR end_marker IS NULL
        GROUP BY road_code
    ),
    up AS (
        SELECT
            road_code,
            road_graph.update_edge_references(s.road_code, s.ids) AS travail
        FROM s
        ORDER BY road_code
    )
    SELECT count(*)
    FROM up
    INTO _set_val_result
    ;

    -- Re-enable triggers
    RAISE NOTICE 'triggers and config';
    SELECT set_config('road.graph.disable.trigger', '0'::text, true)
        INTO _set_config;
    SELECT road_graph.toggle_foreign_key_constraints(TRUE)
        INTO _toggle_triggers;

    RETURN json_build_object(
        'status', 'success',
        'message', 'ok',
        'data', null::json,
        'roads_count', roads_count,
        'edges_count', edges_count,
        'nodes_count', nodes_count,
        'markers_count', markers_zero_count + markers_count
    );
END;
$_$;


-- FUNCTION import_data_from_template_tables(_source_schema text, _source_edges_table text, _source_markers_table text)
COMMENT ON FUNCTION road_graph.import_data_from_template_tables(_source_schema text, _source_edges_table text, _source_markers_table text) IS 'Import data from the given schema and edges & markers source tables';


-- is_node_used_by_other_roads(integer)
CREATE FUNCTION road_graph.is_node_used_by_other_roads(_node_id integer) RETURNS boolean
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


-- FUNCTION is_node_used_by_other_roads(_node_id integer)
COMMENT ON FUNCTION road_graph.is_node_used_by_other_roads(_node_id integer) IS 'Check if the given node is used, in the production schema, by edges which have not been copied into the editing session.

Only the roads crossing the polygon of the editing session are copied. Outside this polygon, the nodes of these roads
can also be used by other roads, which are not visible in the editing schema: these nodes must not be deleted,
and the edges around them must not be merged.

It returns True if such an edge exists. It always returns False in the production schema.';


-- locate_point_on_road_line(geometry, geometry, double precision, double precision, boolean)
CREATE FUNCTION road_graph.locate_point_on_road_line(_line geometry, _point geometry, _min_location double precision DEFAULT 0, _max_location double precision DEFAULT 1, _last_passage boolean DEFAULT false) RETURNS double precision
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


-- FUNCTION locate_point_on_road_line(_line geometry, _point geometry, _min_location double precision, _max_location double precision, _last_passage boolean)
COMMENT ON FUNCTION road_graph.locate_point_on_road_line(_line geometry, _point geometry, _min_location double precision, _max_location double precision, _last_passage boolean) IS 'Locate a point along a part of a linestring, between the two given locations (fractions of its length).

When the line passes several times at the closest distance from the point, for example at the node
where a road ends on itself, the first passage in the given part is used, or the last one if _last_passage is True.
When the line passes only once (with a tolerance of 1 cm), the location of the point along the whole line is used,
even if it is not in the given part.

It returns the location of the point, as a fraction of the length of the whole linestring.
';


-- merge_edges(integer, integer)
CREATE FUNCTION road_graph.merge_edges(id_edge_a integer, id_edge_b integer) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    edge_a record;
    edge_b record;
    edge_to_delete record;
    node_to_be_deleted integer;
    node_geom_to_be_deleted geometry(Point, 2154);
    _set_config text;
BEGIN

    -- Get both edges
    -- edge A
    SELECT INTO edge_a
    *
    FROM road_graph.edges
    WHERE id = id_edge_a;
    IF edge_a.id IS NULL THEN
        RAISE EXCEPTION 'No edge found with id = % ', id_edge_a;
    END IF;

    -- edge B
    SELECT INTO edge_b
    *
    FROM road_graph.edges
    WHERE id = id_edge_b;
    IF edge_b.id IS NULL THEN
        RAISE EXCEPTION 'No edge found with id = % ', id_edge_b;
    END IF;

    -- edge A and B touches
    IF NOT ST_Touches(edge_a.geom, edge_b.geom) THEN
        RAISE NOTICE 'Edges does not touch';
        RETURN FALSE;
    END IF;

    -- RETURN FALSE;
    -- Merge edges: keep the oldest one,
    -- and add geometry from the other one
    edge_to_delete = edge_a;
    IF edge_a.id < edge_b.id OR edge_a.id < edge_b.id THEN
        edge_to_delete = edge_b;
    END IF;
    RAISE NOTICE 'merge_edges - % and %. Delete %', id_edge_a, id_edge_b, edge_to_delete.id
    ;

    -- Get node to be deleted
    node_to_be_deleted = -1;
    IF edge_a.start_node = edge_b.end_node THEN
        node_to_be_deleted = edge_a.start_node;
    END IF;
    IF edge_b.start_node = edge_a.end_node THEN
        node_to_be_deleted = edge_b.start_node;
    END IF;
    node_geom_to_be_deleted = (SELECT geom FROM road_graph.nodes WHERE id = node_to_be_deleted);
    SELECT set_config('road.graph.merge.edges.useless.node', node_to_be_deleted::text, true)
    INTO _set_config
    ;
    RAISE NOTICE 'merge_edges -  % and %. node to be deleted = %', id_edge_a, id_edge_b, node_to_be_deleted
    ;

    -- Delete and UPDATE in the same request
    WITH del AS (
        DELETE FROM road_graph.edges
        WHERE id = edge_to_delete.id
        RETURNING *
    ),
    up AS (
        UPDATE road_graph.edges
        SET geom = ST_LineMerge(ST_Union(geom, edge_to_delete.geom))
        WHERE True
        AND id IN (id_edge_a, id_edge_b)
        AND id != edge_to_delete.id
        RETURNING id, geom
    )
    -- Move the marker 0 of the edge road if it was located on the node to be deleted
    UPDATE road_graph.markers AS m
    SET geom = ST_StartPoint(u.geom)
    FROM up AS u
    WHERE m.road_code = edge_a.road_code
    AND m.code = 0
    AND ST_DWithin(m.geom, node_geom_to_be_deleted, 0.50)
    ;
    SELECT set_config('road.graph.merge.edges.useless.node', '-1', true)
    INTO _set_config
    ;



    RETURN TRUE;

END;
$$;


-- FUNCTION merge_edges(id_edge_a integer, id_edge_b integer)
COMMENT ON FUNCTION road_graph.merge_edges(id_edge_a integer, id_edge_b integer) IS 'Merge two edges by their geometry.
The merged edge is the one with the lowest id. The other edge is deleted.
The node between the two edges is not deleted but its id is stored
in the session variable ''road.graph.merge.edges.useless.node'' for further use if needed.
';


-- merge_editing_session_data(integer)
CREATE FUNCTION road_graph.merge_editing_session_data(_editing_session_id integer) RETURNS boolean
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


-- FUNCTION merge_editing_session_data(_editing_session_id integer)
COMMENT ON FUNCTION road_graph.merge_editing_session_data(_editing_session_id integer) IS 'Copy data from the given editing session into the road_graph schema.

The production nodes without edge located at the same place as a node of the editing session are replaced by this node.';


-- merge_table_linestring_features(text, text, integer, integer)
CREATE FUNCTION road_graph.merge_table_linestring_features(_schema_name text, _table_name text, _feature_id_a integer, _feature_id_b integer) RETURNS json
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


-- merge_two_edges(integer, integer)
CREATE FUNCTION road_graph.merge_two_edges(_edge_id_a integer, _edge_id_b integer) RETURNS text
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


-- FUNCTION merge_two_edges(_edge_id_a integer, _edge_id_b integer)
COMMENT ON FUNCTION road_graph.merge_two_edges(_edge_id_a integer, _edge_id_b integer) IS 'Merge two edges of the same road following each other, used by the action Merge the 2 selected edges.

The edge with the lowest id is kept, and gets the geometry of the other edge (see merge_edges).
The node between the edges is kept if it is used by other edges, for example a road starting on a bridge
above the merged road: the merged edge is then marked as not to be cut at the intersections (no_intersection_cutting).
An exception is raised if the edges do not exist, do not have the same road, or do not follow each other.

It returns the message describing the merge.';


-- refresh_graph_issues(text[], text[], jsonb)
CREATE FUNCTION road_graph.refresh_graph_issues(_checks text[] DEFAULT NULL::text[], _road_codes text[] DEFAULT NULL::text[], _options jsonb DEFAULT NULL::jsonb) RETURNS integer
    LANGUAGE plpgsql
    SET jit TO 'off'
    AS $$
DECLARE
    schema_name text;
    issues_count integer;
BEGIN
    -- The issues are stored in the editing session only:
    -- the name of the schema of the table is replaced when the function is installed in the editing schema
    SELECT n.nspname
    INTO schema_name
    FROM pg_class AS c
    JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE c.oid = 'road_graph.graph_issues'::regclass
    ;
    IF schema_name = 'road_graph' THEN
        RAISE EXCEPTION 'The road graph issues are stored in the editing session only, '
            'with the function road_graph_editing.refresh_graph_issues';
    END IF;

    WITH
    -- Issues found by the checks, with a key identifying the same issue between two runs,
    -- and a rank for the issues with the same key
    found AS MATERIALIZED (
        SELECT
            i.*,
            k.issue_key,
            row_number() OVER (PARTITION BY k.issue_key ORDER BY i.id) AS issue_rank,
            -- Lines of the detail geometry, NULL if there is none
            CASE WHEN NOT ST_IsEmpty(d.lines) THEN d.lines END AS detail_lines
        FROM road_graph.check_graph(_checks, _road_codes, _options) AS i
        CROSS JOIN LATERAL (
            SELECT md5(concat_ws(
                '|', i.check_code, i.road_code, i.edge_ids::text, i.node_ids::text, i.marker_ids::text,
                ST_AsText(ST_SnapToGrid(i.geom, 0.01))
            )) AS issue_key
        ) AS k
        CROSS JOIN LATERAL (
            SELECT ST_Multi(ST_CollectionExtract(i.geom_detail, 2)) AS lines
        ) AS d
        -- Only the issues in the polygon of the editing session: the edges copied with the session
        -- go beyond it, but their issues outside the polygon cannot be fixed
        WHERE NOT EXISTS (SELECT 1 FROM road_graph.editing_sessions AS s WHERE s.geom IS NOT NULL)
        OR EXISTS (
            SELECT 1
            FROM road_graph.editing_sessions AS s
            WHERE ST_Intersects(s.geom, i.geom)
        )
    ),
    -- Stored issues, with the same key and rank.
    -- Only the stored issues of the given checks and roads can be deleted
    stored AS (
        SELECT
            g.id,
            k.issue_key,
            row_number() OVER (PARTITION BY k.issue_key ORDER BY g.id) AS issue_rank,
            (
                (_checks IS NULL OR g.check_code = ANY(_checks))
                AND (
                    _road_codes IS NULL
                    OR g.road_code = ANY(_road_codes)
                    OR Coalesce(g.details->'road_codes', '[]'::jsonb) ?| _road_codes
                )
            ) AS in_scope
        FROM road_graph.graph_issues AS g
        CROSS JOIN LATERAL (
            SELECT md5(concat_ws(
                '|', g.check_code, g.road_code, g.edge_ids::text, g.node_ids::text, g.marker_ids::text,
                ST_AsText(ST_SnapToGrid(g.geom, 0.01))
            )) AS issue_key
        ) AS k
    ),
    -- Issues found and already stored
    matched AS (
        SELECT s.id AS stored_id, f.*
        FROM found AS f
        JOIN stored AS s USING (issue_key, issue_rank)
    ),
    -- Stored issues not found anymore
    deleted AS (
        DELETE FROM road_graph.graph_issues AS g
        USING stored AS s
        WHERE g.id = s.id
        AND s.in_scope
        AND NOT EXISTS (SELECT 1 FROM matched AS m WHERE m.stored_id = s.id)
        RETURNING g.id
    ),
    -- Issues found again: their details and fix action are updated, their fix status is kept
    updated AS (
        UPDATE road_graph.graph_issues AS g
        SET
            check_title = m.check_title,
            severity = m.severity,
            details = m.details,
            fix_action = m.fix_action,
            fix_params = m.fix_params,
            geom_detail = m.detail_lines,
            checked_at = now()::timestamp(0)
        FROM matched AS m
        WHERE g.id = m.stored_id
        RETURNING g.id
    ),
    -- New issues
    inserted AS (
        INSERT INTO road_graph.graph_issues (
            check_code, check_title, severity, road_code, edge_ids, node_ids, marker_ids,
            details, fix_action, fix_params, geom, geom_detail
        )
        SELECT
            f.check_code, f.check_title, f.severity, f.road_code, f.edge_ids, f.node_ids, f.marker_ids,
            f.details, f.fix_action, f.fix_params, f.geom, f.detail_lines
        FROM found AS f
        WHERE NOT EXISTS (
            SELECT 1 FROM matched AS m WHERE m.issue_key = f.issue_key AND m.issue_rank = f.issue_rank
        )
        ORDER BY f.id
        RETURNING id
    )
    -- The deletion is run even if its result is not used
    SELECT (SELECT count(*) FROM updated) + (SELECT count(*) FROM inserted)
    INTO issues_count
    ;

    RETURN issues_count;
END;
$$;


-- FUNCTION refresh_graph_issues(_checks text[], _road_codes text[], _options jsonb)
COMMENT ON FUNCTION road_graph.refresh_graph_issues(_checks text[], _road_codes text[], _options jsonb) IS 'Run the checks of the road graph with the function check_graph, and update the issues stored in the table graph_issues of the editing session.

The parameters are the ones of check_graph: the checks to run and the road codes, all of them if NULL, and the options of the checks.
Only the issues in the polygon of the editing session are stored: the issues of the edges copied beyond it cannot be fixed.

* the stored issues found again keep their id and their fix status, their details and fix action are updated,
* the stored issues of these checks and roads which are not found anymore are deleted,
* the new issues are added.

It only works in the editing schema, with road_graph_editing.refresh_graph_issues.
It returns the number of issues found.';


-- reorder_multilinestring_parts(geometry, text)
CREATE FUNCTION road_graph.reorder_multilinestring_parts(_multilinestring geometry, _road_code text) RETURNS geometry
    LANGUAGE plpgsql
    SET jit TO 'off'
    AS $$
DECLARE
    _result_multilinestring geometry(MULTILINESTRING, 2154);
BEGIN

    -- Return untouched geometry if road code is not given
    IF _road_code IS NULL OR trim(_road_code) = '' THEN
        RETURN _multilinestring;
    END IF;

    -- Return untouched geometry if NULL or not a MultiLineString
    IF Coalesce(ST_GeometryType(_multilinestring), '') != 'ST_MultiLineString' THEN
        RETURN _multilinestring;
    END IF;

    -- Return untouched geometry if there is only one part
    IF ST_NumGeometries(_multilinestring) <= 1 THEN
        RETURN _multilinestring;
    END IF;

    BEGIN
        -- Reorder the geometry parts
        WITH
        -- Order of the edges of the road, in the direction of the road
        ordered_edges AS MATERIALIZED (
            SELECT o.id, min(o.edge_order) AS edge_order
            FROM road_graph.get_ordered_edges(_road_code, -1, 'downstream') AS o
            GROUP BY o.id
        ),
        -- Split the multilinestring into parts
        parts AS (
            SELECT (ST_Dump(_multilinestring)).geom
        ),
        -- Position of the start and end points of each part along the road:
        -- the order of the closest edge of the road, plus the location of the point along this edge, from 0 to 1.
        -- It increases in the direction of the road, without calculating the references of the points
        positions AS (
            SELECT
                p.geom,
                (
                    SELECT o.edge_order + ST_LineLocatePoint(e.geom, ST_StartPoint(p.geom))
                    FROM road_graph.edges AS e
                    JOIN ordered_edges AS o ON o.id = e.id
                    WHERE e.road_code = _road_code
                    AND ST_DWithin(e.geom, ST_StartPoint(p.geom), 50)
                    ORDER BY ST_Distance(e.geom, ST_StartPoint(p.geom)), o.edge_order
                    LIMIT 1
                ) AS start_position,
                (
                    SELECT o.edge_order + ST_LineLocatePoint(e.geom, ST_EndPoint(p.geom))
                    FROM road_graph.edges AS e
                    JOIN ordered_edges AS o ON o.id = e.id
                    WHERE e.road_code = _road_code
                    AND ST_DWithin(e.geom, ST_EndPoint(p.geom), 50)
                    ORDER BY ST_Distance(e.geom, ST_EndPoint(p.geom)), o.edge_order
                    LIMIT 1
                ) AS end_position
            FROM parts AS p
        )
        -- Reassemble the parts in the order of their position along the road,
        -- and reverse the parts in the opposite direction of the road
        SELECT INTO _result_multilinestring
            ST_Multi(
                ST_Collect(
                    CASE WHEN p.start_position > p.end_position THEN ST_Reverse(p.geom) ELSE p.geom END
                    ORDER BY least(p.start_position, p.end_position)
                )
            )
        FROM positions AS p
        -- No result if a part is far from the road: the geometry is returned untouched
        HAVING bool_and(p.start_position IS NOT NULL AND p.end_position IS NOT NULL)
        ;
    EXCEPTION WHEN OTHERS THEN
        _result_multilinestring = _multilinestring;
    END;

    RETURN Coalesce(_result_multilinestring, _multilinestring);

END;
$$;


-- FUNCTION reorder_multilinestring_parts(_multilinestring geometry, _road_code text)
COMMENT ON FUNCTION road_graph.reorder_multilinestring_parts(_multilinestring geometry, _road_code text) IS 'Reorder the parts of the given road MULTILINESTRING based on the graph.

For each part, the position of its start and end points along the road is given by the order of their closest edge
of the road, and by their location along this edge: the parts are ordered by these positions, and reversed
if needed (since the ST_OffsetCurve sometimes does not respect the node order).
The references of the points are not calculated, which is much faster.
The function is not compiled by the JIT: the high costs of the PostGIS functions trigger it, which is slower here.

The geometry is returned untouched if a part is more than 50 m from the road.';


-- split_edge_by_node(record, record, real, real)
CREATE FUNCTION road_graph.split_edge_by_node(edge_record record, node_record record, minimum_distance_from_linestring real, maximum_distance_from_start_end_points real) RETURNS integer
    LANGUAGE plpgsql
    AS $_$
DECLARE
    source_fields text;
    start_geom geometry;
    end_geom geometry;
    id_new_object integer;
    new_edge_record record;
    sql_text text;
    raise_notice text;
    edge_road record;
    is_roundabout boolean;
    previous_crossing_node_creation_pending text;
    previous_ref_calc_disabled text;
    previous_node_already_deleted text;
    split_length_difference float8;
BEGIN
    -- log level
    raise_notice = coalesce(current_setting('road.graph.raise.notice', true), 'no');

    -- Get edge road
    SELECT INTO edge_road
        r.*
    FROM road_graph.roads AS r
    WHERE r.road_code = edge_record.road_code
    ;
    IF edge_road.id IS NULL THEN
        RAISE EXCEPTION 'The road code given for this edge does not exist !';
    END IF;
    is_roundabout = (edge_road.road_type = 'roundabout');

    -- Check point is close enough to the given edge
    IF ST_Distance(node_record.geom, edge_record.geom) > minimum_distance_from_linestring THEN
        RAISE NOTICE 'No edge found close enough to the node : Distance % m > % m ',
            ST_Distance(node_record.geom, edge_record.geom), minimum_distance_from_linestring
        ;
        RETURN NULL;
    END IF;

    -- Check the edge is not already cut
    IF node_record.id IN (edge_record.start_node, edge_record.end_node)
        OR ST_DWithin(node_record.geom, ST_StartPoint(edge_record.geom), 0.50)
        OR ST_DWithin(node_record.geom, ST_EndPoint(edge_record.geom), 0.50)
    THEN
        RAISE NOTICE 'Given edge is already cut for this node which corresponds to its start or end point'
        ;
        RETURN NULL;
    END IF;

    -- Create new geometries
    start_geom := ST_LineSubstring(
        edge_record.geom,
        0,
        ST_LineLocatePoint(edge_record.geom, node_record.geom)
    );
    end_geom := ST_LineSubstring(
        edge_record.geom,
        ST_LineLocatePoint(edge_record.geom, node_record.geom),
        1
    );

    -- Check the cut point is not to close to the start or end point of the given linestring
    IF ST_length(start_geom) < maximum_distance_from_start_end_points
        OR ST_length(end_geom) < maximum_distance_from_start_end_points
    THEN-- Set variable to avoid infinite loops
        RAISE NOTICE 'Abort splitting the edge: given point too close from the edge end points ( < %m)', maximum_distance_from_start_end_points;
        RETURN NULL;
    END IF;

    -- Modify the initial edge :
    -- OA----------(O)----------OB becomes  OA----------(O)
    -- we must get the new edge id beforehand to use it as next_edge_id
    -- For roundabout, do not calculate previous and next edge id
    -- To let the user decide
    -- The quoted schema name "road_graph" is not replaced by the plugin:
    -- the edges of the road_graph_editing schema also use the road_graph sequence
    id_new_object = nextval(pg_get_serial_sequence('"road_graph".edges', 'id'));

    -- The two parts of the split edge must not create nodes at their intersections with the other edges,
    -- nor be split by the existing nodes located under them: these intersections existed before the split.
    -- Without this, each split was propagated to the edges crossing the split edge, and so on,
    -- for example to all the bridges of a highway interchange.
    -- The intersections of the edge being drawn are managed by its own trigger (after_edge_insert_or_update).
    previous_crossing_node_creation_pending = road_graph.get_current_setting(
        'road.graph.edge.crossing.node.creation.pending', 'no'
    );
    PERFORM set_config('road.graph.edge.crossing.node.creation.pending', 'yes', true);

    -- The references of the road are calculated once at the end of this function,
    -- and not after the update of the edge, then after the insertion of the new edge,
    -- and after the update of the next edge by the cascading changes
    previous_ref_calc_disabled = road_graph.get_current_setting('road.graph.edge.ref.calc.disabled', 'no');
    PERFORM set_config('road.graph.edge.ref.calc.disabled', 'yes', true);

    -- The end node of the initial edge is not used by any edge after its update,
    -- until the new edge is inserted: it must not be deleted by the trigger after_edge_insert_or_update.
    -- The variable road.graph.node.already.deleted gives the node which must not be deleted
    previous_node_already_deleted = road_graph.get_current_setting('road.graph.node.already.deleted', '-1');
    PERFORM set_config('road.graph.node.already.deleted', edge_record.end_node::text, true);

    UPDATE road_graph.edges
    SET
        -- Set the geometry
        geom = start_geom,
        -- We must also set the downstream node id column
        end_node = node_record.id,
        -- next edge_id
        next_edge_id = CASE WHEN is_roundabout THEN NULL ELSE id_new_object END,
        -- end_cumulative
        end_cumulative = (end_cumulative - ST_Length(end_geom))
    WHERE id = edge_record.id
    ;
    PERFORM set_config('road.graph.node.already.deleted', previous_node_already_deleted, true);

    -- Get the object fields minus the PK, upstream node & geometry column
    WITH fields AS (
        SELECT json_object_keys(to_json(edge_record.*)) AS field
    )
    SELECT concat ('"', string_agg(field, '", "'), '"')
    INTO source_fields
    FROM fields
    WHERE field NOT IN (
        'id', 'start_node', 'geom',
        'previous_edge_id', 'next_edge_id',
        'start_cumulative', 'uid'
    )
    ;

    -- Check if the new edge geometry does not exists
    -- This avoid to create 2 superimposed edges
    -- especially for roundabouts.
    SELECT INTO new_edge_record
        e.id
    FROM road_graph.edges AS e
    WHERE
        -- use ST_DWithin and not ST_Intersects to use spatial indexing
        -- but keep a tolerance to avoid precision issues
        ST_DWithin(e.geom, end_geom, 1)
        AND (
            ST_Equals(e.geom, end_geom)
            OR ST_Equals(e.geom, ST_ReducePrecision(end_geom, 0.10))
        )
    LIMIT 1
    ;

    -- Create the new edge:
    -- (O)----------OB
    -- Get the values from the original linestring
    -- Only if the geometry does not exists
    IF new_edge_record.id IS NULL
    THEN
        sql_text = format(
            $$
                INSERT INTO road_graph.edges (
                    id,
                    %1$s,
                    start_node,
                    geom,
                    previous_edge_id,
                    next_edge_id,
                    start_cumulative,
                    uid
                )
                WITH source AS (
                    SELECT e.*, r.road_type
                    FROM road_graph.edges AS e
                    JOIN road_graph.roads AS r
                        ON r.road_code = e.road_code
                    WHERE e.id = %2$s::integer
                    LIMIT 1
                )
                SELECT
                    %5$s::integer AS id,
                    %1$s,
                    %3$s::integer AS start_node,
                    '%4$s'::geometry(LINESTRING) AS geom,
                    CASE WHEN road_type = 'roundabout' THEN NULL ELSE %2$s::integer END AS previous_edge_id,
                    CASE WHEN road_type = 'roundabout' THEN NULL ELSE(Nullif(%6$s, -1))::integer END AS next_edge_id,
                    %7$s::real AS start_cumulative,
                    uuid_generate_v4()::text
                FROM source
                LIMIT 1
                RETURNING id
            $$,
            source_fields,
            edge_record.id,
            node_record.id,
            end_geom,
            id_new_object,
            Coalesce(edge_record.next_edge_id, -1),
            Coalesce(edge_record.end_cumulative, 0)
        );

        -- Set again the variables, in case they have been reset by the cascading changes
        PERFORM set_config('road.graph.edge.crossing.node.creation.pending', 'yes', true);
        PERFORM set_config('road.graph.edge.ref.calc.disabled', 'yes', true);
        EXECUTE sql_text
        INTO id_new_object
        ;

        IF raise_notice IN ('info', 'debug') THEN
            RAISE NOTICE '% split_edge_by_node - node n° % %- splitting edge n° % : created edge n° %',
               repeat('    ', pg_trigger_depth()::integer), node_record.id, ST_AsText(node_record.geom), edge_record.id, id_new_object
            ;
        END IF;
    ELSE
        id_new_object = -1;
    END IF;

    -- Restore the variables
    PERFORM set_config(
        'road.graph.edge.crossing.node.creation.pending', previous_crossing_node_creation_pending, true
    );
    PERFORM set_config('road.graph.edge.ref.calc.disabled', previous_ref_calc_disabled, true);

    -- Calculate the references of the two parts of the split edge only.
    -- The geometry of the road has not changed: the references of its other edges are still right.
    -- The stored geometries are rounded to 10 cm by the trigger function aa_before_geometry_insert_or_update:
    -- the length of the road only changes by less than a millimeter, which is negligible.
    -- If the two parts are not as long as the split edge, the references of the whole road are calculated.
    -- Not for the roundabouts, like in the trigger function after_edge_insert_or_update
    IF previous_ref_calc_disabled = 'no' AND NOT is_roundabout THEN
        SELECT sum(ST_Length(e.geom)) - ST_Length(edge_record.geom)
        INTO split_length_difference
        FROM road_graph.edges AS e
        WHERE e.id IN (edge_record.id, id_new_object)
        ;
        IF id_new_object > 0 AND abs(split_length_difference) < 0.005 THEN
            PERFORM road_graph.update_edge_references(
                edge_record.road_code,
                ARRAY[edge_record.id, id_new_object]
            );
        ELSE
            PERFORM road_graph.update_edge_references(edge_record.road_code);
        END IF;
    END IF;

    -- Return True
    RETURN id_new_object;

END;
$_$;


-- FUNCTION split_edge_by_node(edge_record record, node_record record, minimum_distance_from_linestring real, maximum_distance_from_start_end_points real)
COMMENT ON FUNCTION road_graph.split_edge_by_node(edge_record record, node_record record, minimum_distance_from_linestring real, maximum_distance_from_start_end_points real) IS 'Split an edge by a node. The node must be close enough to the edge and not too close from the edge start or end point.
The function returns the id of the new created edge or null if the edge has not been split.';


-- split_table_linestring_feature_by_point(text, text, integer, geometry)
CREATE FUNCTION road_graph.split_table_linestring_feature_by_point(_schema_name text, _table_name text, _feature_id integer, _point geometry) RETURNS json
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


-- toggle_foreign_key_constraints(boolean)
CREATE FUNCTION road_graph.toggle_foreign_key_constraints(_toggle boolean DEFAULT true) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'public', 'pg_temp'
    AS $$
DECLARE
sql_text text;
fkey_item record;
BEGIN

    -- We cannot use SET session_replication_role to (dis-)allow the triggers
    -- since only granted roles can set it.
    -- Drop the foreign key constraints if they exist
    ALTER TABLE road_graph.edges DROP CONSTRAINT IF EXISTS "edges_end_node_fkey";
    ALTER TABLE road_graph.edges DROP CONSTRAINT IF EXISTS "edges_road_code_fkey";
    ALTER TABLE road_graph.edges DROP CONSTRAINT IF EXISTS "edges_start_node_fkey";
    ALTER TABLE road_graph.markers DROP CONSTRAINT IF EXISTS "markers_road_code_fkey";
    ALTER TABLE road_graph.roads DROP CONSTRAINT IF EXISTS "roads_road_scale_fkey";

    -- add the foreign key constraint if needed
    IF _toggle THEN
        ALTER TABLE road_graph.edges ADD CONSTRAINT "edges_end_node_fkey"
            FOREIGN KEY (end_node) REFERENCES road_graph.nodes(id)
            ON UPDATE CASCADE ON DELETE RESTRICT;
        ALTER TABLE road_graph.edges ADD CONSTRAINT "edges_road_code_fkey"
            FOREIGN KEY (road_code) REFERENCES road_graph.roads(road_code)
            ON UPDATE CASCADE ON DELETE RESTRICT;
        ALTER TABLE road_graph.edges ADD CONSTRAINT "edges_start_node_fkey"
            FOREIGN KEY (start_node) REFERENCES road_graph.nodes(id)
            ON UPDATE CASCADE ON DELETE RESTRICT;
        ALTER TABLE road_graph.markers ADD CONSTRAINT "markers_road_code_fkey"
            FOREIGN KEY (road_code) REFERENCES road_graph.roads(road_code)
            ON UPDATE CASCADE ON DELETE RESTRICT;
        ALTER TABLE road_graph.roads ADD CONSTRAINT "roads_road_scale_fkey" FOREIGN KEY (road_class)
            REFERENCES road_graph.glossary_road_class(code)
            ON UPDATE CASCADE ON DELETE RESTRICT;
    END IF;

    RETURN True;
END;
$$;


-- FUNCTION toggle_foreign_key_constraints(_toggle boolean)
COMMENT ON FUNCTION road_graph.toggle_foreign_key_constraints(_toggle boolean) IS 'Deactivate or reactivate the foreign key constraints to ease
the merging road_graph_editing data into road_graph schema.
It is also used when importing data from templates.

Under the hood, it drops or drops & creates the constraint
depending on the value of the _toggle parameter
';


-- update_edge_references(text, integer[], integer[])
CREATE FUNCTION road_graph.update_edge_references(_road_code text DEFAULT NULL::text, _edge_ids integer[] DEFAULT NULL::integer[], _from_edge_ids integer[] DEFAULT NULL::integer[]) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    edge record;
    _run_build_cache boolean;
    _set_config text;
    _use_cache boolean;
    raise_notice text;
    from_edge_order integer;
BEGIN
    -- Check if we must log
    raise_notice = road_graph.get_current_setting('road.graph.raise.notice', 'no');

    -- Deactivate triggers
    SELECT set_config('road.graph.disable.trigger', '1'::text, true)
    INTO _set_config;

    -- If there is less than 2 edges, we do not use cache
    -- since it will not be useful and will raise an exception ( by function get_ordered_edges)
    SELECT INTO _use_cache
        CASE
            WHEN (SELECT COUNT(*) FROM road_graph.edges AS e WHERE e.road_code = _road_code) < 2 THEN False
            ELSE True
        END
    ;
    IF raise_notice IN ('info', 'debug') THEN
        RAISE NOTICE '% update_edge_references road n° % - Use cache %',
            repeat('    ', pg_trigger_depth()::integer), _road_code, _use_cache
        ;
    END IF;

    -- Build road & marker objects cache for speeding up linear referencing
    -- It is always built again, since the road graph has been modified:
    -- it also removes the outdated cache of a road which has now less than 2 edges
    IF _road_code IS NOT NULL THEN
        SELECT road_graph.build_road_cached_objects(_road_code)
        INTO _run_build_cache;
    END IF;

    -- Only the edges downstream of the given edges are updated: the references of a point
    -- only depend on the geometry of the road upstream of it. The first edge is the given edge
    -- with the lowest order in the road, stored in the cache. The edges without order,
    -- for example after a gap without next edge, are also updated.
    -- All the edges of the road are updated if none of the given edges has an order
    IF _from_edge_ids IS NOT NULL AND _road_code IS NOT NULL AND _use_cache THEN
        SELECT min((r.edge_orders->>(f.id::text))::integer)
        INTO from_edge_order
        FROM road_cache AS r, unnest(_from_edge_ids) AS f(id)
        WHERE r.road_code = _road_code
        ;
        IF from_edge_order IS NOT NULL THEN
            SELECT array_agg(e.id)
            INTO _edge_ids
            FROM road_graph.edges AS e, road_cache AS r
            WHERE e.road_code = _road_code
            AND r.road_code = _road_code
            AND (_edge_ids IS NULL OR e.id = ANY(_edge_ids))
            AND Coalesce((r.edge_orders->>(e.id::text))::integer >= from_edge_order, True)
            ;
            -- No edge to update
            IF _edge_ids IS NULL THEN
                PERFORM set_config('road.graph.disable.trigger', '0'::text, true);
                RETURN True;
            END IF;
        END IF;
    END IF;

    -- Get edges references
    WITH s AS (
        SELECT
            e.road_code, e.id,
            x.*
        FROM
            road_graph.edges AS e,
            json_to_record(
                -- 2nd parameter is TRUE so that we use precomputed object cache
                road_graph.get_edge_references(e.id, _use_cache)
            ) AS x (
                start_marker integer, start_abscissa real, start_cumulative real,
                end_marker integer, end_abscissa real, end_cumulative real
            )
        WHERE True
        AND (_road_code IS NULL OR e.road_code = _road_code)
        AND (_edge_ids IS NULL OR e.id = ANY (_edge_ids))
    )
    UPDATE road_graph.edges AS e
    SET (
        start_marker, start_abscissa, start_cumulative,
        end_marker, end_abscissa, end_cumulative
    ) = (
        s.start_marker, s.start_abscissa, s.start_cumulative,
        s.end_marker, s.end_abscissa, s.end_cumulative
    )
    FROM s
    WHERE s.id = e.id
    ;

    -- Go back to original setting
    SELECT set_config('road.graph.disable.trigger', '0'::text, true)
    INTO _set_config;

    -- Return boolean
    RETURN True
    ;

END;
$$;


-- FUNCTION update_edge_references(_road_code text, _edge_ids integer[], _from_edge_ids integer[])
COMMENT ON FUNCTION road_graph.update_edge_references(_road_code text, _edge_ids integer[], _from_edge_ids integer[]) IS 'Find the edges corresponding to the optionaly given _road_code and _edges_ids
and calculate their start and end points references.
This method calculates the road cached objects to speed of the process
for big roads with many edges.

If _from_edge_ids is given with _road_code, only the edges downstream of the most upstream of these edges are updated,
including this edge: the references of a point only depend on the geometry of the road upstream of it.
The edges without order in the road, for example after a gap without next edge, are also updated.
All the edges are updated if none of the given edges is found in the order of the road.
';


-- update_managed_object_linked_geometries()
CREATE FUNCTION road_graph.update_managed_object_linked_geometries() RETURNS trigger
    LANGUAGE plpgsql
    AS $_$
DECLARE
    new_jsonb jsonb;
    old_jsonb jsonb;
    managed_object record;
    primary_key_field text;
    old_end_points geometry;
    linked record;
    linked_jsonb jsonb;
    linked_start record;
    linked_end record;
    start_marker_code integer;
    start_abscissa real;
    end_marker_code integer;
    end_abscissa real;
    cumulative_sql text;
    substring_jsonb jsonb;
    linked_geom geometry;
    sql_text text;
    updated_number integer = 0;
    -- Maximum distance between the end points of two lines considered as connected
    tolerance constant real = 0.05;
BEGIN
    -- Trigger disabled by session variable, for example when merging the editing session,
    -- when the managed objects are updated from the road graph, when splitting or merging lines,
    -- or when this trigger updates the linked lines (to avoid a cascade of updates)
    IF road_graph.get_current_setting('road.graph.disable.trigger', '0') = '1'
        OR road_graph.get_current_setting('road.graph.disable.linked.geometries', '0') = '1'
    THEN
        RETURN NEW;
    END IF;

    -- Only for the updates of the geometry
    IF TG_OP != 'UPDATE' OR NEW.geom IS NULL OR OLD.geom IS NULL
        OR ST_Equals(NEW.geom, OLD.geom)
    THEN
        RETURN NEW;
    END IF;

    new_jsonb = to_jsonb(NEW);
    old_jsonb = to_jsonb(OLD);

    -- Check the table has the needed reference fields
    IF NOT new_jsonb ?& ARRAY['road_code', 'start_marker_code', 'start_abscissa', 'end_marker_code', 'end_abscissa'] THEN
        RAISE NOTICE 'The table "%"."%" does not have the reference fields needed to update the linked lines !',
            TG_TABLE_SCHEMA, TG_TABLE_NAME;
        RETURN NEW;
    END IF;

    -- Only for the lines registered as managed objects
    SELECT o.*
    INTO managed_object
    FROM road_graph.managed_objects AS o
    WHERE o.schema_name = TG_TABLE_SCHEMA
    AND o.table_name = TG_TABLE_NAME
    LIMIT 1
    ;
    IF managed_object IS NULL THEN
        RAISE NOTICE 'The table "%"."%" is not registered as managed object in the road graph system !',
            TG_TABLE_SCHEMA, TG_TABLE_NAME;
        RETURN NEW;
    END IF;
    IF lower(managed_object.geometry_type) NOT IN ('linestring', 'multilinestring') THEN
        RETURN NEW;
    END IF;

    -- The linked lines follow the edited line only if it stays on the same road
    IF Coalesce(trim(new_jsonb->>'road_code'), '') = ''
        OR new_jsonb->>'road_code' IS DISTINCT FROM old_jsonb->>'road_code'
    THEN
        RETURN NEW;
    END IF;

    -- Nothing to do if the references have not changed.
    -- The references of NEW must have been calculated before, for example by the trigger
    -- trg_calculate_managed_object_references (BEFORE trigger, run before this AFTER trigger)
    IF (new_jsonb->>'start_marker_code', new_jsonb->>'start_abscissa')
        IS NOT DISTINCT FROM (old_jsonb->>'start_marker_code', old_jsonb->>'start_abscissa')
        AND (new_jsonb->>'end_marker_code', new_jsonb->>'end_abscissa')
        IS NOT DISTINCT FROM (old_jsonb->>'end_marker_code', old_jsonb->>'end_abscissa')
    THEN
        RETURN NEW;
    END IF;

    -- Get the table primary key field
    SELECT a.attname
    INTO primary_key_field
    FROM pg_index AS i
    JOIN pg_attribute AS a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
    WHERE i.indrelid = TG_RELID AND i.indisprimary
    LIMIT 1
    ;
    IF primary_key_field IS NULL THEN
        RAISE NOTICE 'The table "%"."%" does not have a primary key !', TG_TABLE_SCHEMA, TG_TABLE_NAME;
        RETURN NEW;
    END IF;

    -- Start and end points of the line before its modification
    old_end_points = ST_Collect(
        ST_StartPoint(ST_GeometryN(ST_Multi(OLD.geom), 1)),
        ST_EndPoint(ST_GeometryN(ST_Multi(OLD.geom), ST_NumGeometries(ST_Multi(OLD.geom))))
    );

    -- Disable the triggers on the updated linked lines:
    -- their references are set here, and they must not update their own linked lines
    PERFORM set_config('road.graph.disable.trigger', '1', true);
    PERFORM set_config('road.graph.disable.linked.geometries', '1', true);

    -- Loop over the other lines of the same road
    -- whose start or end point touched the start or end point of the line before its modification
    sql_text = format(
        $SQL$
        SELECT to_jsonb(t) AS feature
        FROM %1$I.%2$I AS t
        WHERE t.%3$I::text != $1
        AND t.road_code = $2
        AND ST_DWithin(t.geom, $3, $4)
        AND ST_DWithin(
            ST_Collect(
                ST_StartPoint(ST_GeometryN(ST_Multi(t.geom), 1)),
                ST_EndPoint(ST_GeometryN(ST_Multi(t.geom), ST_NumGeometries(ST_Multi(t.geom))))
            ),
            $3, $4
        )
        $SQL$,
        TG_TABLE_SCHEMA,
        TG_TABLE_NAME,
        primary_key_field
    );
    FOR linked IN EXECUTE sql_text
        USING old_jsonb->>primary_key_field, new_jsonb->>'road_code', old_end_points, tolerance
    LOOP
        linked_jsonb = linked.feature;

        -- Current references of the linked line, in the road direction
        SELECT
            (linked_jsonb->>'start_marker_code')::integer AS marker_code,
            (linked_jsonb->>'start_abscissa')::real AS abscissa
        INTO linked_start;
        SELECT
            (linked_jsonb->>'end_marker_code')::integer AS marker_code,
            (linked_jsonb->>'end_abscissa')::real AS abscissa
        INTO linked_end;
        IF linked_start.marker_code IS NULL OR linked_start.abscissa IS NULL
            OR linked_end.marker_code IS NULL OR linked_end.abscissa IS NULL
        THEN
            CONTINUE;
        END IF;

        start_marker_code = linked_start.marker_code;
        start_abscissa = linked_start.abscissa;
        end_marker_code = linked_end.marker_code;
        end_abscissa = linked_end.abscissa;
        cumulative_sql = '';

        IF (linked_start.marker_code, linked_start.abscissa) < (
            (old_jsonb->>'start_marker_code')::integer, (old_jsonb->>'start_abscissa')::real
        ) THEN
            -- The linked line is upstream: it ended at the start of the line.
            -- Its end must follow the new start of the line
            IF (new_jsonb->>'start_marker_code', new_jsonb->>'start_abscissa')
                IS NOT DISTINCT FROM (old_jsonb->>'start_marker_code', old_jsonb->>'start_abscissa')
            THEN
                CONTINUE;
            END IF;
            end_marker_code = (new_jsonb->>'start_marker_code')::integer;
            end_abscissa = (new_jsonb->>'start_abscissa')::real;
            IF linked_jsonb ? 'end_cumulative' AND new_jsonb ? 'start_cumulative' THEN
                cumulative_sql = format(', end_cumulative = %L::real', new_jsonb->>'start_cumulative');
            END IF;
        ELSIF (linked_end.marker_code, linked_end.abscissa) > (
            (old_jsonb->>'end_marker_code')::integer, (old_jsonb->>'end_abscissa')::real
        ) THEN
            -- The linked line is downstream: it started at the end of the line.
            -- Its start must follow the new end of the line
            IF (new_jsonb->>'end_marker_code', new_jsonb->>'end_abscissa')
                IS NOT DISTINCT FROM (old_jsonb->>'end_marker_code', old_jsonb->>'end_abscissa')
            THEN
                CONTINUE;
            END IF;
            start_marker_code = (new_jsonb->>'end_marker_code')::integer;
            start_abscissa = (new_jsonb->>'end_abscissa')::real;
            IF linked_jsonb ? 'start_cumulative' AND new_jsonb ? 'end_cumulative' THEN
                cumulative_sql = format(', start_cumulative = %L::real', new_jsonb->>'end_cumulative');
            END IF;
        ELSE
            -- The linked line overlaps the line: it is not modified
            CONTINUE;
        END IF;

        -- The line has been extended over the whole linked line: it cannot be calculated
        IF (start_marker_code, start_abscissa) >= (end_marker_code, end_abscissa) THEN
            RAISE NOTICE 'The linked line "%"."%" % = % is not modified: its new start references % + % are not before its new end references % + %',
                TG_TABLE_SCHEMA, TG_TABLE_NAME, primary_key_field, linked_jsonb->>primary_key_field,
                start_marker_code, start_abscissa, end_marker_code, end_abscissa
            ;
            CONTINUE;
        END IF;

        -- Build the new geometry of the linked line from its new references,
        -- keeping its offset and side
        BEGIN
            substring_jsonb = road_graph.get_road_substring_from_references(
                linked_jsonb->>'road_code',
                start_marker_code, start_abscissa,
                end_marker_code, end_abscissa,
                Coalesce((linked_jsonb->>'offset')::real, 0.0::real),
                Coalesce(linked_jsonb->>'side', 'right')
            );
        EXCEPTION WHEN OTHERS THEN
            RAISE NOTICE 'The geometry of the linked line "%"."%" % = % cannot be calculated: %',
                TG_TABLE_SCHEMA, TG_TABLE_NAME, primary_key_field, linked_jsonb->>primary_key_field, SQLERRM
            ;
            CONTINUE;
        END;
        linked_geom = ST_GeomFromGeoJSON(substring_jsonb->>'geom');
        IF linked_geom IS NULL OR ST_IsEmpty(linked_geom) THEN
            CONTINUE;
        END IF;
        linked_geom = ST_SetSRID(linked_geom, 2154);

        -- Adapt the geometry to the type of the table
        IF lower(managed_object.geometry_type) = 'linestring' THEN
            linked_geom = ST_LineMerge(linked_geom);
            IF GeometryType(linked_geom) != 'LINESTRING' THEN
                RAISE NOTICE 'The geometry of the linked line "%"."%" % = % is not a single linestring',
                    TG_TABLE_SCHEMA, TG_TABLE_NAME, primary_key_field, linked_jsonb->>primary_key_field
                ;
                CONTINUE;
            END IF;
        ELSE
            linked_geom = ST_Multi(linked_geom);
        END IF;

        -- Update the geometry and the references of the linked line
        EXECUTE format(
            $SQL$
            UPDATE %1$I.%2$I
            SET
                geom = $1,
                start_marker_code = $2, start_abscissa = $3,
                end_marker_code = $4, end_abscissa = $5
                %4$s
            WHERE %3$I::text = $6
            $SQL$,
            TG_TABLE_SCHEMA,
            TG_TABLE_NAME,
            primary_key_field,
            cumulative_sql
        )
        USING
            linked_geom,
            start_marker_code, start_abscissa,
            end_marker_code, end_abscissa,
            linked_jsonb->>primary_key_field
        ;
        updated_number = updated_number + 1;
    END LOOP;

    -- Re-enable the triggers
    PERFORM set_config('road.graph.disable.linked.geometries', '0', true);
    PERFORM set_config('road.graph.disable.trigger', '0', true);

    IF updated_number > 0 THEN
        RAISE NOTICE 'Number of linked lines updated in "%"."%": %', TG_TABLE_SCHEMA, TG_TABLE_NAME, updated_number;
    END IF;

    RETURN NEW;
END;
$_$;


-- FUNCTION update_managed_object_linked_geometries()
COMMENT ON FUNCTION road_graph.update_managed_object_linked_geometries() IS 'Trigger function updating the lines of a managed object table
which were connected to the start or the end of an updated line.

The linked lines are the other lines of the same road whose start or end point touched (5 cm tolerance)
the start or end point of the line before its modification:

* an upstream linked line gets the new start references of the line as end references,
* a downstream linked line gets the new end references of the line as start references,
* the cumulative distances are also updated if the fields exist.

Their geometry is built again with the function get_road_substring_from_references,
keeping their offset and side: they are shortened or extended to stay connected.
A linked line is not modified if its new references are not ordered (the line has been extended over it).

It must be used in an AFTER UPDATE OF geom trigger, so that the references of the updated line
are already calculated, for example by the trigger trg_calculate_managed_object_references.
The function road_graph.add_managed_objects_triggers creates this trigger, named trg_update_managed_object_linked_geometries.

The table must be registered in road_graph.managed_objects with a line geometry type, and have the fields
road_code, start_marker_code, start_abscissa, end_marker_code and end_abscissa.

The trigger is disabled by the session variables road.graph.disable.trigger
or road.graph.disable.linked.geometries set to 1.';


-- update_managed_objects_on_graph_change(text, text, text[], jsonb)
CREATE FUNCTION road_graph.update_managed_objects_on_graph_change(_schema_name text, _table_name text, _road_codes text[], _impacts jsonb DEFAULT NULL::jsonb) RETURNS integer
    LANGUAGE plpgsql
    AS $_$
DECLARE
    sql_text text;
    table_exists boolean;
    managed_object record;
    updated_stats_geometry jsonb;
    updated_stats_references jsonb;
    merged_last_updated_objects_ids integer[];
    updated_stats jsonb;
    update_count integer;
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

    -- CHOIX IMPORTANT
    -- Lorsqu'on demande la modification de la géométrie,
    -- il faut toujours au préalable recalculer d'abord les références
    -- de début et de fin à partir du nouveau graphe,
    -- pour ensuite adapter la géométrie (si jamais les edges support ont été modifiés)
    -- Cela assure que le début et la fin des lignes des données métiers restent
    -- les "mêmes" sur le terrain (ex: début à cette maison, et fin à ce carrefour)
    -- Par contre on ne calcule pas les offset et side (pour respecter cette donnée)

    -- Update objects references in both cases
    -- But when we do it before updating geometries, we should not modify the offset and side values

    SELECT road_graph.update_table_references_from_geometries(
        _schema_name,
        _table_name,
        _road_codes,
        CASE
            WHEN managed_object.update_policy_on_graph_change = 'geometry'
                THEN False
            ELSE True
        END,
        _impacts
    )
    INTO updated_stats_references
    ;
    IF updated_stats_references IS NULL THEN
        updated_stats_references = jsonb_build_object(
            'nb', 0,
            'last_updated_objects_ids', ARRAY[]::integer[]
        );
    END IF;
    updated_stats = updated_stats_references;

    IF managed_object.update_policy_on_graph_change = 'geometry' THEN
        -- Update geometries based on references
        SELECT road_graph.update_table_geometries_from_references(
            _schema_name,
            _table_name,
            _road_codes,
            _impacts
        )
        INTO updated_stats_geometry
        ;
        IF updated_stats_geometry IS NULL THEN
            updated_stats_geometry = jsonb_build_object(
                'nb', 0,
                'last_updated_objects_ids', ARRAY[]::integer[]
            );
        END IF;
        -- Get combined stats
        -- RAISE NOTICE '--------------';
        -- RAISE NOTICE 'refs, %', updated_stats_references::json;
        -- RAISE NOTICE 'geoms, %', updated_stats_geometry::json;
        merged_last_updated_objects_ids = (
            WITH a AS (
                SELECT t FROM jsonb_array_elements(
                        CASE
                        WHEN jsonb_typeof(updated_stats_references->'last_updated_objects_ids') = 'array'
                        THEN updated_stats_references->'last_updated_objects_ids'
                        ELSE '[]'
                        END
                ) AS t
                UNION
                SELECT t FROM jsonb_array_elements(
                        CASE
                        WHEN jsonb_typeof(updated_stats_geometry->'last_updated_objects_ids') = 'array'
                        THEN updated_stats_geometry->'last_updated_objects_ids'
                        ELSE '[]'
                        END
                ) AS t
            )
            SELECT array_agg(t ORDER BY t)
            FROM a
        );
        -- RAISE NOTICE 'merged_last_updated_objects_ids, %', merged_last_updated_objects_ids;
        -- RAISE NOTICE '--------------';


        updated_stats = jsonb_build_object(
            'nb',
            array_length(merged_last_updated_objects_ids, 1),
            'last_updated_objects_ids',
            merged_last_updated_objects_ids
        )
        ;

    END IF;

    -- Check results
    IF updated_stats IS NULL OR Coalesce((updated_stats->>'nb')::integer, 0) = 0 THEN
        RAISE NOTICE 'No object updated for %.%', _schema_name, _table_name;
        updated_stats = jsonb_build_object(
            'nb', 0,
            'last_updated_objects_ids', '[]'::jsonb
        );
    END IF;
    -- Update the managed_objects table
    -- The list of the updated objects is emptied if no object has been updated:
    -- it must only contain the objects updated by the last change of the road graph
    EXECUTE format(
        $SQL$
            UPDATE road_graph.managed_objects AS o
            SET (
                last_updated_objects_ids,
                last_update
            ) = (
                ARRAY[%3$s]::integer[],
                now()::timestamp(0)
            )
            WHERE o.schema_name = '%1$I'
            AND o.table_name = '%2$I'
        $SQL$,
        _schema_name,
        _table_name,
        -- convert json array to string like 1,3,10
        (
            SELECT array_to_string(array_agg(j)::text[], ',')
            FROM jsonb_array_elements(
                CASE
                    WHEN jsonb_typeof(updated_stats->'last_updated_objects_ids') = 'array'
                        THEN updated_stats->'last_updated_objects_ids'
                    ELSE '[]'
                END
            ) AS j
        )
    );

    -- Return the number of updated features, or NULL if no object has been updated
    RETURN Nullif((updated_stats->>'nb')::integer, 0);

END;
$_$;


-- FUNCTION update_managed_objects_on_graph_change(_schema_name text, _table_name text, _road_codes text[], _impacts jsonb)
COMMENT ON FUNCTION road_graph.update_managed_objects_on_graph_change(_schema_name text, _table_name text, _road_codes text[], _impacts jsonb) IS 'Updates managed objects geometries or references when the road graph changes.
It uses the information stored in the road_graph.managed_objects table.
The parameter _impacts, returned by the function get_editing_session_impacts, allows to update only the objects
which may be impacted by the modifications of an editing session. All the objects of the given roads are updated if it is NULL.';


-- update_road_edges_neighbours(text, integer)
CREATE FUNCTION road_graph.update_road_edges_neighbours(_road_code text, _start_node integer) RETURNS boolean
    LANGUAGE plpgsql
    AS $$
DECLARE
    edge record;
BEGIN
    WITH ordered_edges AS (
        SELECT *
        FROM road_graph.get_ordered_edges(
            _road_code,
            -- get edge ID corresponding to the given start node
            (
                SELECT e.id
                FROM road_graph.edges AS e
                WHERE e.start_node = _start_node
                AND e.road_code = _road_code
            ),
            'downstream'
        )
    ),
    neighbours AS (
        SELECT
            *,
            lag(o.id) OVER(ORDER BY o.edge_order) AS previous_edge_id,
            lead(o.id) OVER(ORDER BY o.edge_order) AS next_edge_id
        FROM ordered_edges AS o
        ORDER BY o.edge_order
    )
    UPDATE road_graph.edges AS e
    SET
        previous_edge_id = n.previous_edge_id,
        next_edge_id = n.next_edge_id
    FROM neighbours AS n
    WHERE e.id = n.id
    ;

    -- Return boolean
    RETURN True
    ;

END;
$$;


-- FUNCTION update_road_edges_neighbours(_road_code text, _start_node integer)
COMMENT ON FUNCTION road_graph.update_road_edges_neighbours(_road_code text, _start_node integer) IS 'Try to calculate the previous_edge_id and next_edge_id of the given road edges based on the edge proximity
and an initial node given
';


-- update_table_geometries_from_references(text, text, text[], jsonb)
CREATE FUNCTION road_graph.update_table_geometries_from_references(_schema_name text, _table_name text, _road_codes text[], _impacts jsonb DEFAULT NULL::jsonb) RETURNS jsonb
    LANGUAGE plpgsql
    AS $_$
DECLARE
    road_code text;
    update_count integer;
    sql_text text;
    table_exists boolean;
    primary_key_field text;
    needed_fields text[];
    managed_object record;
    table_cols text[];
    updated_stats record;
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
            RAISE NOTICE 'The table "%"."%" does not contain the necessary fields to update geometries from references !', _schema_name, _table_name;
            RETURN NULL;
    END IF;

    -- Update geometries based on references
    -- and geometry type of the managed object
    -- We filter the objects to update based on the given road codes
    -- We must check if the road_graph function returns a valid geometry
    sql_text = format(
        $SQL$
            WITH get_geom AS (
                SELECT
                    mo.%1$I AS id,
                    road_graph.get_managed_object_geometry_from_references(
                        mo.road_code::text,
                        %9$s,
                        %6$s,
                        %7$s
                    )->'geom' AS geom
                FROM
                    %2$I.%3$I AS mo
                WHERE (
                    mo.road_code = ANY(string_to_array('%4$s', ',')::text[])
                    OR '%4$s' = ''
                )
                AND (%8$s)
            ),
            updated_objects AS (
                SELECT
                    g.id,
                    CASE
                        WHEN g.geom = 'null'::jsonb THEN NULL
                        ELSE ST_GeomFromGeoJSON(g.geom)
                    END::geometry(%5$s, 2154) AS geom
                FROM get_geom AS g
            ),
            run_update AS (
                UPDATE %2$I.%3$I AS mo
                SET
                    geom = ST_ReducePrecision(u.geom, 0.01)
                FROM updated_objects AS u
                WHERE mo.%1$I = u.id
                AND u.geom IS NOT NULL
                AND (
                    mo.geom IS NULL
                    OR NOT ST_Equals(
                        ST_ReducePrecision(mo.geom, 0.01),
                        ST_ReducePrecision(u.geom, 0.01)
                    )
                )
                RETURNING mo.*
            )
            SELECT
                count(r.*) AS nb,
                array_agg(r.%1$I) AS last_updated_objects_ids
            FROM run_update AS r
        $SQL$,
        -- 1
        primary_key_field,
        -- 2
        _schema_name,
        -- 3
        _table_name,
        -- 4 : list of road codes
        Coalesce(array_to_string(_road_codes::text[], ','), ''),
        -- 5 : geometry type
        managed_object.geometry_type,
        -- Use default values for side and offset if columns does not exists or value is NULL
        -- else we need to cast to the expected function parameter formats
        -- 6
        CASE WHEN 'offset' = ANY(table_cols) THEN 'Coalesce(mo."offset"::real, 0.0::real)' ELSE '0.0::real' END,
        -- 7
        CASE WHEN 'side' = ANY(table_cols) THEN 'Coalesce(mo.side::text, ''right''::text) ' ELSE '''right''::text' END,
        -- 8 : filter of the impacted objects
        CASE
            WHEN _impacts IS NULL THEN 'TRUE'
            ELSE road_graph.get_managed_objects_impacts_filter(managed_object.geometry_type, table_cols, 'geom')
        END,
        -- used fields: we need to cast the values taken from the managed table
        -- The end references are NULL for the points
        -- 9
        CASE
            WHEN lower(managed_object.geometry_type) = 'point'
            THEN 'mo.marker_code::integer, mo.abscissa::real, NULL::integer, NULL::real'
            ELSE 'mo.start_marker_code::integer, mo.start_abscissa::real, mo.end_marker_code::integer, mo.end_abscissa::real'
        END
    );
    RAISE NOTICE 'sql = %', sql_text;
    -- Disable the trigger updating the linked lines:
    -- all the objects are calculated from their own references
    PERFORM set_config('road.graph.disable.linked.geometries', '1', true);
    EXECUTE sql_text
    INTO updated_stats
    USING _impacts;
    -- Re-enable the trigger updating the linked lines
    PERFORM set_config('road.graph.disable.linked.geometries', '0', true);

    RETURN to_jsonb(updated_stats);

END;
$_$;


-- FUNCTION update_table_geometries_from_references(_schema_name text, _table_name text, _road_codes text[], _impacts jsonb)
COMMENT ON FUNCTION road_graph.update_table_geometries_from_references(_schema_name text, _table_name text, _road_codes text[], _impacts jsonb) IS 'Update the given table geometries based on the references. This function needs the table to be listed in the table road_graph.managed_objects.
The objects whose geometry cannot be calculated are not updated, and a warning is raised.
The parameter _impacts, returned by the function get_editing_session_impacts, allows to update only the objects
which may be impacted by the modifications of an editing session. All the objects of the given roads are updated if it is NULL.';


-- update_table_references_from_geometries(text, text, text[], boolean, jsonb)
CREATE FUNCTION road_graph.update_table_references_from_geometries(_schema_name text, _table_name text, _road_codes text[], _update_offset_and_side boolean DEFAULT true, _impacts jsonb DEFAULT NULL::jsonb) RETURNS jsonb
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


--
-- PostgreSQL database dump complete
--
