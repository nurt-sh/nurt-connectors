-- What each write mode left in its table: its rows, and, of the history, how many of them are
-- each key's current version.
SELECT 'appended', count(*) FROM appended;
SELECT 'replaced', count(*) FROM replaced;
SELECT 'merged', count(*) FROM merged;
SELECT 'versioned', count(*), count(*) FILTER (WHERE _nurt_is_current) FROM versioned;
