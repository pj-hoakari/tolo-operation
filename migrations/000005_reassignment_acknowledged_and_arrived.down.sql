ALTER TABLE reassignments DROP CONSTRAINT reassignments_status_check;
UPDATE reassignments SET status = 'directed' WHERE status = 'acknowledged';
UPDATE reassignments SET status = 'applied' WHERE status = 'arrived';
ALTER TABLE reassignments ADD CONSTRAINT reassignments_status_check CHECK (status IN ('directed', 'applied'));
