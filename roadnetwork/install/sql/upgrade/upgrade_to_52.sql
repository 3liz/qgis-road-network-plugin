-- Managed objects: road code of the references calculated at the middle of the lines, and changed
-- when the geometry has drifted away from its road
--
-- The trigger calculate_managed_object_references:
-- * calculates the road of a line without road code at its middle, and not at its start point,
--   which is often on an intersection,
-- * calculates the offset and the side of a line at its middle,
-- * replaces the road code kept by an update of the geometry by the closest road, when the geometry
--   has drifted away from its road, for example when the road code is a read-only field of the form:
--   the reference point (the point, or the middle of the line) is closer to another road,
--   and farther from its road than before, by more than the tolerance (10 m by default,
--   session variable road.graph.road.code.drift.tolerance), or more than 50 m away from it.
--
-- New function get_geometry_reference_point, giving the point, or the middle of the line.

-- get_geometry_reference_point(geometry)
CREATE OR REPLACE FUNCTION road_graph.get_geometry_reference_point(_geom geometry) RETURNS geometry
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


-- calculate_managed_object_references()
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
        start_references = road_graph.get_reference_from_point(
            CASE
                WHEN lower(GeometryType(NEW.geom)) = 'linestring'
                    THEN ST_StartPoint(NEW.geom)
                -- hopefully the last part is really the end part of the multilinestring
                ELSE ST_StartPoint(ST_GeometryN(NEW.geom, 1))
            END,
            object_road_code
        );
        end_references = road_graph.get_reference_from_point(
            CASE
                WHEN lower(GeometryType(NEW.geom)) = 'linestring'
                    THEN ST_EndPoint(NEW.geom)
                -- hopefully the last part is really the end part of the multilinestring
                ELSE ST_EndPoint(ST_GeometryN(NEW.geom, ST_NumGeometries(NEW.geom)))
            END,
            object_road_code
        );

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
