-- Fini does not support a downgrade after the change to quest documents.
SELECT RAISE(ABORT, 'Fini does not support a downgrade after migration 33.');
