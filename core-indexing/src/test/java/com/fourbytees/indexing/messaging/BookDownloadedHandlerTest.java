package com.fourbytees.indexing.messaging;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.events.BookDownloaded;
import com.fourbytees.common.model.BookClaim;
import com.fourbytees.indexing.service.IndexingFixture;
import com.google.gson.Gson;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class BookDownloadedHandlerTest {
    private final IndexingFixture f = new IndexingFixture();
    private final com.fourbytees.common.spi.KeyValueStore<Integer, Integer> retries =
            f.coord.map(SystemConstants.MAP_BOOK_RETRIES);
    private final BookDownloadedHandler handler =
            new BookDownloadedHandler(f.orchestrator, retries, f.bookState, f.config);

    private static String event(int bookId) {
        return new Gson().toJson(new BookDownloaded("evt-" + bookId, bookId, "document:" + bookId));
    }

    @Test
    void indexedBookIsAcknowledged() throws Exception {
        f.downloaded(1, "ocean wave");
        var decision = handler.handle(event(1));
        assertEquals(BookDownloadedHandler.Action.ACK, decision.action());
        assertEquals(1, decision.bookId());
    }

    @Test
    void duplicateIsAcknowledged() throws Exception {
        f.downloaded(1, "ocean wave");
        handler.handle(event(1));
        assertEquals(BookDownloadedHandler.Action.ACK, handler.handle(event(1)).action());
        assertEquals(1, f.writer.writes.get());
    }

    @Test
    void bookOwnedByAnotherNodeIsRedelivered() throws Exception {
        f.downloaded(2, "ocean wave");
        f.bookState.put(2, SystemConstants.STATE_INDEXING);
        f.coord.<Integer, BookClaim>map(SystemConstants.MAP_BOOK_CLAIMS)
                .put(2, new BookClaim("other", System.currentTimeMillis()));
        assertEquals(BookDownloadedHandler.Action.RECOVER, handler.handle(event(2)).action());
    }

    @Test
    void repeatedFailuresEndInTheDeadLetterQueue() {
        f.bookState.put(3, SystemConstants.STATE_DOWNLOADED);
        assertEquals(BookDownloadedHandler.Action.RECOVER, handler.handle(event(3)).action());
        assertEquals(SystemConstants.STATE_DOWNLOADED, f.bookState.get(3));
        assertEquals(BookDownloadedHandler.Action.RECOVER, handler.handle(event(3)).action());
        var last = handler.handle(event(3));
        assertEquals(BookDownloadedHandler.Action.DEAD_LETTER, last.action());
        assertTrue(last.dlqPayload().contains("\"book_id\":3"));
        assertTrue(last.dlqPayload().contains("\"attempts\":3"));
        assertEquals(SystemConstants.STATE_FAILED, f.bookState.get(3));
    }

    @Test
    void successClearsTheRetryCounter() throws Exception {
        f.bookState.put(4, SystemConstants.STATE_DOWNLOADED);
        handler.handle(event(4));
        assertEquals(1, retries.get(4));
        f.downloaded(4, "ocean wave");
        assertEquals(BookDownloadedHandler.Action.ACK, handler.handle(event(4)).action());
        assertNull(retries.get(4));
    }

    @Test
    void malformedMessageGoesStraightToTheDeadLetterQueue() {
        var decision = handler.handle("{this is not json");
        assertEquals(BookDownloadedHandler.Action.DEAD_LETTER, decision.action());
        assertNotNull(decision.dlqPayload());
    }

    @Test
    void emptyMessageGoesToTheDeadLetterQueue() {
        assertEquals(BookDownloadedHandler.Action.DEAD_LETTER, handler.handle("").action());
    }

    @Test
    void invalidBookIdFailedStateAndRepeatedUnclaimableBooksRouteToDlqWithoutInfiniteLoop() {
        assertEquals(BookDownloadedHandler.Action.DEAD_LETTER, handler.handle(event(0)).action());
        assertEquals(BookDownloadedHandler.Action.DEAD_LETTER, handler.handle(event(-5)).action());

        f.bookState.put(55, SystemConstants.STATE_FAILED);
        assertEquals(BookDownloadedHandler.Action.DEAD_LETTER, handler.handle(event(55)).action());

        assertEquals(BookDownloadedHandler.Action.RECOVER, handler.handle(event(77)).action());
        assertEquals(BookDownloadedHandler.Action.RECOVER, handler.handle(event(77)).action());
        var finalDecision = handler.handle(event(77));
        assertEquals(BookDownloadedHandler.Action.DEAD_LETTER, finalDecision.action());
        assertTrue(finalDecision.dlqPayload().contains("\"book_id\":77"));
        assertNull(retries.get(77));
    }
}
