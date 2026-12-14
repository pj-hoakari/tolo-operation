DELETE FROM staff_messages WHERE kind = 'report';
ALTER TABLE staff_messages DROP CONSTRAINT staff_messages_report_priority_check;
ALTER TABLE staff_messages DROP COLUMN priority;
ALTER TABLE staff_messages DROP CONSTRAINT staff_messages_kind_check;
ALTER TABLE staff_messages ADD CONSTRAINT staff_messages_kind_check CHECK (kind IN ('staff_message', 'guidance_info'));
