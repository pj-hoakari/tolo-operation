ALTER TABLE reassignments DROP CONSTRAINT reassignments_status_check;
UPDATE reassignments SET status = 'arrived' WHERE status = 'applied';
ALTER TABLE reassignments ADD CONSTRAINT reassignments_status_check CHECK (status IN ('directed', 'acknowledged', 'arrived'));
