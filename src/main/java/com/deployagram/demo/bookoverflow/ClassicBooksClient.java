package com.deployagram.demo.bookoverflow;

import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.client.annotation.Client;

@Client("${classicbooks.url}")
interface ClassicBooksClient {

    @Get(value = "/ClassicBooks/random", produces = MediaType.APPLICATION_JSON)
    BookSuggestion getBook();
}
