package io.durque.postgres;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;

/** Only the W3C traceparent crosses the durable queue, never tracestate or baggage. */
final class TraceParent {
    private static final String HEADER = "traceparent";
    private static final W3CTraceContextPropagator PROPAGATOR =
            W3CTraceContextPropagator.getInstance();
    private static final TextMapGetter<String> GETTER =
            (carrier, key) -> HEADER.equals(key) ? carrier : null;

    private String value;

    private TraceParent() {}

    static String capture() {
        var context = Context.current();
        if (!Span.fromContext(context).getSpanContext().isValid()) {
            return null;
        }
        var carrier = new TraceParent();
        PROPAGATOR.inject(
                context,
                carrier,
                (target, key, value) -> {
                    if (HEADER.equals(key)) {
                        target.value = value;
                    }
                });
        return carrier.value;
    }

    static Scope open(String traceParent) {
        return traceParent == null
                ? Scope.noop()
                : PROPAGATOR.extract(Context.root(), traceParent, GETTER).makeCurrent();
    }
}
