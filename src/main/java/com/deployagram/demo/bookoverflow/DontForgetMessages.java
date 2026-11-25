package com.deployagram.demo.bookoverflow;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/** Builds the Avro DontForgetMessage that BookOverflow publishes for a suggestion. */
final class DontForgetMessages {

    private static final Schema MESSAGE_SCHEMA = loadSchema();

    private DontForgetMessages() {
    }

    static GenericRecord of(String email, BookSuggestion book) {
        Schema suggestionSchema = MESSAGE_SCHEMA.getField("suggestion").schema();
        List<CharSequence> authors = new ArrayList<>(book.authors());
        GenericRecord suggestion = new GenericRecordBuilder(suggestionSchema)
                .set("name", book.name())
                .set("edition", book.edition())
                .set("format", book.format())
                .set("authors", authors)
                .build();
        return new GenericRecordBuilder(MESSAGE_SCHEMA)
                .set("email", email)
                .set("suggestion", suggestion)
                .build();
    }

    private static Schema loadSchema() {
        try (InputStream schema = DontForgetMessages.class.getResourceAsStream("/avro/dont_forget_message.avsc")) {
            return new Schema.Parser().parse(schema);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
