-- Existing executions remain runnable without a parent trace. Never persist tracing baggage.
alter table durque.runs add column traceparent text;
