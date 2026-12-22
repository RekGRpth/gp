/* contrib/gp/gp--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION gp" to load this file. \quit

-- Distributed queries call the functions here as the session user.  The
-- extension goes to the segments with the OIDs of the coordinator: the
-- queries the coordinator serializes for a segment name these objects by
-- their OIDs
GRANT USAGE ON SCHEMA gp TO PUBLIC;

-- The bucket of a key among nbuckets
CREATE FUNCTION gp.bucket(nbuckets int, VARIADIC key "any")
RETURNS int
AS 'MODULE_PATHNAME', 'gp_bucket'
LANGUAGE C IMMUTABLE PARALLEL SAFE;

-- The segment of a bucket of a colocation group
-- The segment this server runs as: the ownership conditions of the
-- gathered rows compare it, and the planner folds it to a constant
CREATE FUNCTION gp.self_segment()
RETURNS int4
AS 'MODULE_PATHNAME', 'gp_self_segment'
LANGUAGE C IMMUTABLE STRICT;

-- Whether the segment that runs the query owns the row of the key: the
-- map of the group rides in the query, and a row answers when the map
-- names the segment that runs it
CREATE FUNCTION gp.row_owned(nbuckets int, map int[], VARIADIC key "any")
RETURNS boolean
AS 'MODULE_PATHNAME', 'gp_row_owned'
LANGUAGE C IMMUTABLE;



-- The segment this server is: 0 on the coordinator, and its number on a
-- segment.  A row of a distributed table keeps its segment there, and
-- answers per row come with the pushdown of the MPP planner.
CREATE FUNCTION gp.segment_id() RETURNS int4
AS 'MODULE_PATHNAME', 'gp_segment_id_fn'
LANGUAGE C VOLATILE;



-- The rows of a query from every segment of the cluster, among them the
-- segment that asks.  The query returns the columns the caller says it
-- does.  It runs on a segment, written by the planner of the coordinator
-- into the queries of a redistributed join
CREATE FUNCTION gp.peer_query(sql text)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'gp_peer_query'
LANGUAGE C VOLATILE;

-- The rows of the motion, as the planner of the coordinator estimates
-- them: the estimate rides in the call, and the planner of the segment
-- reads it here instead of guessing by the default of a set-returning
-- function
CREATE FUNCTION gp.peer_query_rows(internal)
RETURNS internal
AS 'MODULE_PATHNAME', 'gp_peer_query_rows'
LANGUAGE C STRICT;

CREATE FUNCTION gp.peer_query(sql text, rows integer)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'gp_peer_query'
LANGUAGE C VOLATILE SUPPORT gp.peer_query_rows;

-- The marker of an init plan candidate: the column binds the marker to
-- the scanned table, the number names the candidate of the rewrite.  The
-- planner keeps the call in the scan of the planned subquery, and the
-- rewrite finds the candidate of an init plan by the number; a marker
-- the rewrite left behind answers true
CREATE FUNCTION gp.initplan_mark(anyelement, integer)
RETURNS bool
AS 'MODULE_PATHNAME', 'gp_initplan_mark'
LANGUAGE C VOLATILE;

-- The marker of a motion over a table of the query: the column binds the
-- marker to its table, the text is the serialized fragment the motion
-- pulls, and the number is the estimate of its rows.  The planner of the
-- segment reads the arguments and answers the table with the pull of the
-- motion, so the join keeps the statistics of the real table; the
-- function itself never runs
CREATE FUNCTION gp.motion_scan(anyelement, text, integer)
RETURNS bool
AS 'MODULE_PATHNAME', 'gp_motion_scan'
LANGUAGE C VOLATILE;

-- Execute the serialized fragment of a query in this session and answer its
-- rows.  The pull of a motion asks every peer for its fragment with this
-- call in a session of its own, instead of the workers of the interconnect.
-- The executor checks the permissions of the caller as for any query, and
-- only the planner of a peer writes the calls
CREATE FUNCTION gp.fragment_exec(fragment text)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'gp_fragment_exec'
LANGUAGE C VOLATILE;

-- Read the spooled answer of a definition of the statement back by its
-- key: the file the first execution of the definition wrote under the
-- data directory.  The columns of the answer are named by the caller, the
-- way a pull names them for gp.fragment_exec
CREATE FUNCTION gp.spool_scan(key text)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'gp_spool_scan'
LANGUAGE C VOLATILE;

-- Attach the exported snapshots of a distributed statement to this backend,
-- so a fragment dispatched over libpq reads the same state as its nested
-- motions.  The coordinator's dispatcher calls this on the segments in the
-- transaction of the fragment; a name is an unguessable secret of the
-- exporting transaction, as in SET TRANSACTION SNAPSHOT
CREATE FUNCTION gp.attach_statement_snapshots(map text)
RETURNS void
AS 'MODULE_PATHNAME', 'gp_attach_statement_snapshots'
LANGUAGE C STRICT;

-- Make every session read the policy of a table again
CREATE FUNCTION gp.policy_changed(relation regclass)
RETURNS void
AS 'MODULE_PATHNAME', 'gp_policy_changed'
LANGUAGE C STRICT;

-- Stop the server of the node the function runs on: the fast stop, the
-- same that pg_ctl -m fast sends.  The superuser alone, for the stop
-- takes the sessions of every user with it
CREATE FUNCTION gp.stop_node()
RETURNS text
AS 'MODULE_PATHNAME', 'gp_stop_node'
LANGUAGE C VOLATILE;

REVOKE ALL ON FUNCTION gp.stop_node() FROM PUBLIC;

-- The tail of the log of the server the function runs on: the
-- operator reads the logs of the segments by dispatching the call
CREATE FUNCTION gp.log_tail(lines int DEFAULT 50)
RETURNS SETOF text
AS 'MODULE_PATHNAME', 'gp_log_tail'
LANGUAGE C VOLATILE STRICT;

REVOKE ALL ON FUNCTION gp.log_tail(int) FROM PUBLIC;

