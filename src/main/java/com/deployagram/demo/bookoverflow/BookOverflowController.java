package com.deployagram.demo.bookoverflow;

import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.QueryValue;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;

/** GET /BookOverflow/suggestion?email=... returns a book for the reader. */
@Controller("/BookOverflow")
class BookOverflowController {

    private final BookOverflowService service;

    BookOverflowController(BookOverflowService service) {
        this.service = service;
    }

    @ExecuteOn(TaskExecutors.BLOCKING)
    @Get(value = "/suggestion", produces = MediaType.APPLICATION_JSON)
    BookSuggestion suggestion(@QueryValue String email) {
        return service.recommend(email);
    }
}
