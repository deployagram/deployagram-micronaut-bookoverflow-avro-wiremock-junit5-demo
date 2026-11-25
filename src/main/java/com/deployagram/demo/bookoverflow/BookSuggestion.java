package com.deployagram.demo.bookoverflow;

import io.micronaut.serde.annotation.Serdeable;

import java.util.List;

/** A book, as ClassicBooks supplies it and BookOverflow returns it. */
@Serdeable
public record BookSuggestion(String name, String edition, String format, List<String> authors) {
}
