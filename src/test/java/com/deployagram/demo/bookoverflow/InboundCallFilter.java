package com.deployagram.demo.bookoverflow;

import io.micronaut.http.HttpRequest;
import io.micronaut.http.MutableHttpResponse;
import io.micronaut.http.annotation.Filter;
import io.micronaut.http.filter.HttpServerFilter;
import io.micronaut.http.filter.ServerFilterChain;
import org.reactivestreams.Publisher;

/**
 * Records each request to BookOverflow when it arrives. The test records the response (see {@link InboundCalls}),
 * because Micronaut answers some requests, such as one with no email, before a server filter sees the response.
 */
@Filter("/BookOverflow/**")
class InboundCallFilter implements HttpServerFilter {

    @Override
    public Publisher<MutableHttpResponse<?>> doFilter(HttpRequest<?> request, ServerFilterChain chain) {
        InboundCalls.recorder().recordRequest(request.getMethodName(), request.getUri().toString(),
                request.getHeaders().asMap(), null);
        return chain.proceed(request);
    }
}
