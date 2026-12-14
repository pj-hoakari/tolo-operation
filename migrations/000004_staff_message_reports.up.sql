ALTER TABLE staff_messages DROP CONSTRAINT staff_messages_kind_check;
ALTER TABLE staff_messages ADD CONSTRAINT staff_messages_kind_check CHECK (kind IN ('staff_message', 'guidance_info', 'report'));
ALTER TABLE staff_messages ADD COLUMN priority TEXT CHECK (priority IN ('low', 'medium', 'high', 'critical'));
ALTER TABLE staff_messages ADD CONSTRAINT staff_messages_report_priority_check CHECK ((kind = 'report') = (priority IS NOT NULL));
