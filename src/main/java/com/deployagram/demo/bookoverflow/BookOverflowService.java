package com.deployagram.demo.bookoverflow;

import jakarta.inject.Singleton;

/** Suggests a book for a reader: asks ClassicBooks for one, publishes the suggestion, and returns the book. */
@Singleton
class BookOverflowService {

    private final ClassicBooksClient classicBooks;
    private final SuggestionPublisher publisher;

    BookOverflowService(ClassicBooksClient classicBooks, SuggestionPublisher publisher) {
        this.classicBooks = classicBooks;
        this.publisher = publisher;
    }

    BookSuggestion recommend(String email) {
        BookSuggestion book = classicBooks.getBook();
        publisher.publish(email, DontForgetMessages.of(email, book));
        return book;
    }
}
