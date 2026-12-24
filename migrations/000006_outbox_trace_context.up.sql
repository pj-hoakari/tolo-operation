ALTER TABLE outbox_messages ADD COLUMN trace_context JSONB NOT NULL DEFAULT '{}';
